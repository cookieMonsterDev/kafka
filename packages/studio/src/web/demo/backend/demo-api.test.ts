import { afterEach, describe, expect, it, vi } from 'vitest';
import type { ApiVersionsResponse } from '../../../shared/contracts/cluster';
import type { ScanResult } from '../../../shared/contracts/debug';
import type { StudioEvent } from '../../../shared/contracts/event';
import type {
  GroupDetailResponse,
  GroupListResponse,
  GroupSummaryListResponse,
  RemoveGroupMembersResponse,
  StreamsGroupDetailResponse,
  StreamsGroupListResponse,
} from '../../../shared/contracts/group';
import type { MessageRecord, MessagesPageResponse } from '../../../shared/contracts/message';
import type { BurstProgress, ProduceResponse } from '../../../shared/contracts/produce';
import type { StreamChannelReady, StreamFrame } from '../../../shared/contracts/stream';
import type { TopicDetailResponse, TopicListResponse } from '../../../shared/contracts/topic';
import { DemoApi } from './demo-api';

const BASE = 'http://studio.test';

function call(api: DemoApi, method: string, path: string, body?: unknown): Response {
  return api.handle(method, new URL(path, BASE), body);
}

async function callJson<T>(api: DemoApi, method: string, path: string, body?: unknown): Promise<T> {
  const response = call(api, method, path, body);
  expect(response.ok, `${method} ${path} → ${String(response.status)}`).toBe(true);
  return (await response.json()) as T;
}

function decode(value: string | null): string | null {
  return value === null ? null : new TextDecoder().decode(Uint8Array.from(atob(value), (char) => char.charCodeAt(0)));
}

interface Frame {
  readonly event: string;
  readonly data: unknown;
}

function openStream(api: DemoApi, path: string): { frames: Frame[]; ended: () => boolean; close: () => void } {
  const frames: Frame[] = [];
  let ended = false;
  const cleanup = api.openStream(
    new URL(path, BASE),
    (event, data) => frames.push({ event, data }),
    () => {
      ended = true;
    },
  );
  if (cleanup === null) throw new Error(`no stream at ${path}`);
  return { frames, ended: () => ended, close: cleanup };
}

afterEach(() => {
  vi.useRealTimers();
});

describe('DemoApi', () => {
  it('reports a connected three-broker cluster with seeded topics', async () => {
    const api = new DemoApi();

    await expect(callJson(api, 'GET', '/api/cluster')).resolves.toMatchObject({ connected: true, brokerCount: 3 });
    const { topics } = await callJson<TopicListResponse>(api, 'GET', '/api/topics');
    expect(topics.map((topic) => topic.name)).toEqual([
      'audit-log',
      'customer-profiles',
      'inventory.updates',
      'orders',
      'payments',
    ]);
  });

  it('is deterministic for the same seed, so every visit opens on the same data', async () => {
    const page = (api: DemoApi) => callJson<MessagesPageResponse>(api, 'GET', '/api/topics/orders/messages?limit=5');
    const [first, second] = await Promise.all([page(new DemoApi()), page(new DemoApi())]);
    expect(first.messages.map((message) => message.value)).toEqual(second.messages.map((message) => message.value));
  });

  it('returns a produced record from the next tail read, base64-encoded like the real server', async () => {
    const api = new DemoApi();

    const produced = await callJson<ProduceResponse>(api, 'POST', '/api/produce', {
      topic: 'audit-log',
      messages: [{ key: 'k-1', value: 'hello', headers: { origin: 'test' } }],
    });
    const page = await callJson<MessagesPageResponse>(api, 'GET', '/api/topics/audit-log/messages?limit=1');

    const message = page.messages[0];
    expect(message?.offset).toBe(produced.results[0]?.offset);
    expect(decode(message?.key ?? null)).toBe('k-1');
    expect(decode(message?.value ?? null)).toBe('hello');
    expect(decode(message?.headers.origin ?? null)).toBe('test');
  });

  it('treats from=latest as a tail read returning the most recent limit records, matching the server', async () => {
    const api = new DemoApi();

    const [omitted, explicitLatest] = await Promise.all([
      callJson<MessagesPageResponse>(api, 'GET', '/api/topics/orders/messages?limit=20'),
      callJson<MessagesPageResponse>(api, 'GET', '/api/topics/orders/messages?from=latest&limit=20'),
    ]);

    expect(explicitLatest.messages).toHaveLength(20);
    expect(explicitLatest.messages).toEqual(omitted.messages);

    const singlePartition = await callJson<MessagesPageResponse>(
      api,
      'GET',
      '/api/topics/orders/messages?partition=0&from=latest&limit=5',
    );
    expect(singlePartition.messages).toHaveLength(5);
    const p0Range = singlePartition.ranges.find((range) => range.partition === 0);
    expect(singlePartition.messages.at(-1)?.offset).toBe(String(Number(p0Range?.high) - 1));

    await callJson(api, 'POST', '/api/topics', { topic: 'empty-topic', numPartitions: 1 });
    const empty = await callJson<MessagesPageResponse>(
      api,
      'GET',
      '/api/topics/empty-topic/messages?from=latest&limit=200',
    );
    expect(empty.messages).toEqual([]);
  });

  it('uses the server error envelope for invalid and conflicting requests', async () => {
    const api = new DemoApi();

    const duplicate = call(api, 'POST', '/api/topics', { topic: 'orders' });
    expect(duplicate.status).toBe(409);
    await expect(duplicate.json()).resolves.toEqual({
      error: { code: 'topic_already_exists', message: 'topic "orders" already exists' },
    });
    expect(call(api, 'POST', '/api/topics', { topic: 'bad name!' }).status).toBe(400);
    expect(call(api, 'GET', '/api/topics/missing').status).toBe(404);
  });

  it('summarizes each consumer group from the same figures as its detail page', async () => {
    const api = new DemoApi();

    const plain = await callJson<GroupListResponse>(api, 'GET', '/api/groups');
    const listed = await callJson<GroupSummaryListResponse>(api, 'GET', '/api/groups?summary=true');
    expect(listed.groups.map(({ groupId }) => groupId)).toEqual(plain.groups.map(({ groupId }) => groupId));
    for (const group of listed.groups) {
      const detail = await callJson<GroupDetailResponse>(api, 'GET', `/api/groups/${group.groupId}`);
      expect(group).toMatchObject({ state: detail.state, memberCount: detail.members.length });
    }
    expect(listed.groups.some((group) => group.totalLag !== null)).toBe(true);
  });

  it('lists and describes a seeded streams group, and 404s an unknown one', async () => {
    const api = new DemoApi();

    const listed = await callJson<StreamsGroupListResponse>(api, 'GET', '/api/streams-groups');
    expect(listed.groups).toEqual([{ groupId: 'order-totals', protocolType: 'streams' }]);
    const detail = await callJson<StreamsGroupDetailResponse>(api, 'GET', '/api/streams-groups/order-totals');
    expect(detail).toMatchObject({ groupId: 'order-totals', state: 'Stable' });
    expect(detail.members).toHaveLength(2);
    expect(call(api, 'GET', '/api/streams-groups/missing').status).toBe(404);
  });

  it('serves the API versions of every broker, including APIs the client does not implement', async () => {
    const api = new DemoApi();

    const { brokers } = await callJson<ApiVersionsResponse>(api, 'GET', '/api/cluster/api-versions');
    expect(brokers.map(({ nodeId }) => nodeId)).toEqual([1, 2, 3]);
    const apis = brokers[0]?.apis ?? [];
    expect(apis.find(({ apiKey }) => apiKey === 0)).toMatchObject({ apiName: 'Produce', version: 13 });
    expect(apis.find(({ apiKey }) => apiKey === 88)).toMatchObject({ isImplemented: false, version: null });
  });

  it('creates a topic with config overrides and reports them as non-default', async () => {
    const api = new DemoApi();

    await callJson(api, 'POST', '/api/topics', {
      topic: 'shipments',
      numPartitions: 2,
      replicationFactor: 3,
      configEntries: { 'retention.ms': '3600000' },
    });
    const detail = await callJson<TopicDetailResponse>(api, 'GET', '/api/topics/shipments');

    expect(detail.partitions.map((partition) => partition.replicas.length)).toEqual([3, 3]);
    expect(detail.configs.find((config) => config.name === 'retention.ms')).toMatchObject({
      value: '3600000',
      isDefault: false,
    });
  });

  it('rejects an offset reset while the group has members, as a broker does', async () => {
    const api = new DemoApi();
    const reset = { topic: 'orders', partitions: [{ partition: 0, to: 'latest' }] };

    expect(call(api, 'POST', '/api/groups/order-fulfillment/offsets/reset', reset).status).toBe(409);

    const group = await callJson<GroupDetailResponse>(api, 'GET', '/api/groups/order-fulfillment');
    const removed = await callJson<RemoveGroupMembersResponse>(
      api,
      'POST',
      '/api/groups/order-fulfillment/members/remove',
      { members: [...group.members.map((member) => ({ memberId: member.memberId })), { memberId: 'gone' }] },
    );
    // 25 is UNKNOWN_MEMBER_ID, what a broker reports for a member id the group doesn't know.
    expect(removed.members.map((member) => member.errorCode)).toEqual([0, 0, 0, 25]);
    await callJson(api, 'POST', '/api/groups/order-fulfillment/offsets/reset', reset);

    const after = await callJson<GroupDetailResponse>(api, 'GET', '/api/groups/order-fulfillment');
    expect(after.state).toBe('Empty');
    expect(after.partitionLag.find((entry) => entry.partition === 0)?.lag).toBe('0');
  });

  it('streams tailed records and reports the tail as consume activity', async () => {
    const api = new DemoApi();
    const tail = openStream(api, '/api/topics/payments/tail?partition=1');
    const activity = openStream(api, '/api/events');

    await callJson(api, 'POST', '/api/produce', { topic: 'payments', messages: [{ value: 'p1', partition: 1 }] });
    await callJson(api, 'POST', '/api/produce', { topic: 'payments', messages: [{ value: 'p0', partition: 0 }] });

    expect(tail.frames.map((frame) => decode((frame.data as MessageRecord).value))).toEqual(['p1']);
    expect(activity.frames.map((frame) => (frame.data as StudioEvent).kind)).toEqual(['produce', 'consume', 'produce']);
  });

  it('ends a tail of an unknown topic with a tail-error frame', () => {
    const api = new DemoApi();
    const tail = openStream(api, '/api/topics/missing/tail');

    expect(tail.frames).toEqual([{ event: 'tail-error', data: { message: 'topic "missing" does not exist' } }]);
    expect(tail.ended()).toBe(true);
  });

  it('streams debug scan progress and a result over a fetch response body', async () => {
    const api = new DemoApi();
    await callJson(api, 'POST', '/api/produce', {
      topic: 'orders',
      messages: [{ key: 'needle', value: JSON.stringify({ orderId: 'needle', total: 1 }) }],
    });

    const response = call(api, 'POST', '/api/debug/scan', {
      topics: ['orders'],
      predicates: [{ field: 'value.orderId', operator: 'eq', value: 'needle' }],
      maxRecords: 10_000,
    });
    const text = await response.text();

    expect(response.headers.get('content-type')).toBe('text/event-stream');
    const result = JSON.parse(/event: result\ndata: (.*)\n\n/.exec(text)?.[1] ?? 'null') as ScanResult;
    expect(result.matched).toBe(1);
    expect(result.records[0]?.topic).toBe('orders');
    expect(result.complete).toBe(true);
  });

  it('runs a burst at its rate and reports progress until it completes', async () => {
    vi.useFakeTimers();
    const api = new DemoApi();

    const { jobId } = await callJson<{ jobId: string }>(api, 'POST', '/api/produce/burst', {
      topic: 'audit-log',
      template: { key: 'k-{{seq}}', value: 'v-{{seq}}' },
      count: 25,
      ratePerSecond: 100,
    });
    const progress = openStream(api, `/api/produce/burst/${jobId}`);
    vi.advanceTimersByTime(300);

    const last = progress.frames.at(-1)?.data as BurstProgress;
    expect(last).toMatchObject({ sent: 25, total: 25, status: 'completed' });
    expect(progress.ended()).toBe(true);
    const page = await callJson<MessagesPageResponse>(api, 'GET', '/api/topics/audit-log/messages?limit=1');
    expect(decode(page.messages[0]?.key ?? null)).toBe('k-24');
  });

  it('answers demo shell commands and explains the ones that need an installed Studio', async () => {
    const api = new DemoApi();
    const { id } = await callJson<{ id: string }>(api, 'POST', '/api/terminal/sessions');
    const shell = openStream(api, `/api/terminal/sessions/${id}/events`);
    const output = () => shell.frames.map((frame) => (frame.data as { data?: string }).data ?? '').join('');

    await callJson(api, 'POST', `/api/terminal/sessions/${id}/input`, { data: 'kafka topic list\r' });
    expect(output()).toContain('orders\r\npayments');

    await callJson(api, 'POST', `/api/terminal/sessions/${id}/input`, { data: 'topic delete orders\r' });
    expect(output()).toContain(`isn't available in the browser demo`);

    await callJson(api, 'POST', `/api/terminal/sessions/${id}/input`, { data: 'exit\r' });
    expect(shell.frames.at(-1)?.event).toBe('exit');
    expect(shell.ended()).toBe(true);
  });

  it('reports input to a closed shell session as a 404, like the real server', () => {
    const response = call(new DemoApi(), 'POST', '/api/terminal/sessions/missing/input', { data: 'x' });

    expect(response.status).toBe(404);
  });

  it('refuses a tail with an invalid partition instead of streaming nothing', () => {
    expect(
      new DemoApi().openStream(
        new URL('/api/topics/orders/tail?partition=abc', BASE),
        () => {},
        () => {},
      ),
    ).toBeNull();
  });

  it('explains that features without a demo simulation need an installed Studio', async () => {
    const response = call(new DemoApi(), 'GET', '/api/debug/schemas');

    expect(response.status).toBe(501);
    await expect(response.json()).resolves.toMatchObject({ error: { code: 'not_in_demo' } });
  });
});

describe('DemoApi stream channel', () => {
  function openChannel(api: DemoApi): ReturnType<typeof openStream> & { readonly channelId: string } {
    const channel = openStream(api, '/api/streams');
    const ready = channel.frames.shift();
    if (ready?.event !== 'ready') throw new Error('the channel did not start with ready');
    return { ...channel, channelId: (ready.data as StreamChannelReady).channelId };
  }

  function subscribe(api: DemoApi, channelId: string, id: string, path: string): Response {
    return call(api, 'POST', `/api/streams/${channelId}/subscriptions`, { id, path });
  }

  function unsubscribe(api: DemoApi, channelId: string, id: string): Response {
    return call(api, 'DELETE', `/api/streams/${channelId}/subscriptions/${id}`);
  }

  const produce = (api: DemoApi, value: string) =>
    callJson(api, 'POST', '/api/produce', { topic: 'payments', messages: [{ value, partition: 0 }] });

  it('sends ready with a fresh channel id on each connection', () => {
    const api = new DemoApi();

    const first = openChannel(api);
    const second = openChannel(api);

    expect(first.channelId).not.toBe('');
    expect(second.channelId).not.toBe(first.channelId);
  });

  it('wraps each event of a subscribed stream in a frame carrying the subscription id', async () => {
    const api = new DemoApi();
    const channel = openChannel(api);

    const response = subscribe(api, channel.channelId, 'tail-1', '/api/topics/payments/tail?partition=0');
    expect(response.status).toBe(201);
    await expect(response.json()).resolves.toEqual({ id: 'tail-1' });
    await produce(api, 'p0');

    expect(channel.frames.map(({ event }) => event)).toEqual(['frame']);
    const frame = channel.frames[0]?.data as StreamFrame;
    expect(frame).toMatchObject({ id: 'tail-1', event: 'message' });
    expect(decode((frame.data as MessageRecord).value)).toBe('p0');
  });

  it('sends end when the stream route closes the subscription, and frees its id', () => {
    const api = new DemoApi();
    const channel = openChannel(api);

    expect(subscribe(api, channel.channelId, 'tail-1', '/api/topics/missing/tail').status).toBe(201);

    expect(channel.frames).toEqual([
      {
        event: 'frame',
        data: { id: 'tail-1', event: 'tail-error', data: { message: 'topic "missing" does not exist' } },
      },
      { event: 'end', data: { id: 'tail-1' } },
    ]);
    expect(subscribe(api, channel.channelId, 'tail-1', '/api/events').status).toBe(201);
  });

  it('stops a subscription on DELETE, idempotently, without sending end', async () => {
    const api = new DemoApi();
    const channel = openChannel(api);
    subscribe(api, channel.channelId, 'tail-1', '/api/topics/payments/tail');

    expect(unsubscribe(api, channel.channelId, 'tail-1').status).toBe(200);
    expect(unsubscribe(api, channel.channelId, 'tail-1').status).toBe(200);
    await produce(api, 'after');

    expect(channel.frames).toEqual([]);
  });

  it('stops every subscription when the channel closes', async () => {
    const api = new DemoApi();
    const channel = openChannel(api);
    const activity = openStream(api, '/api/events');
    subscribe(api, channel.channelId, 'tail-1', '/api/topics/payments/tail');
    subscribe(api, channel.channelId, 'events-1', '/api/events');

    channel.close();
    await produce(api, 'after');

    expect(channel.frames).toEqual([]);
    // Only the produce itself: the closed tail no longer reports consume activity.
    expect(activity.frames.map((frame) => (frame.data as StudioEvent).kind)).toEqual(['produce']);
    expect(subscribe(api, channel.channelId, 'tail-2', '/api/events').status).toBe(404);
  });

  it('answers an unknown channel, unknown path, duplicate id and invalid request with the server statuses', async () => {
    const api = new DemoApi();
    const { channelId } = openChannel(api);
    subscribe(api, channelId, 'events-1', '/api/events');

    const unknownChannel = subscribe(api, 'nope', 'x', '/api/events');
    expect(unknownChannel.status).toBe(404);
    await expect(unknownChannel.json()).resolves.toMatchObject({ error: { code: 'unknown_channel' } });

    for (const path of ['/api/nowhere', '/api/produce/burst/missing', '/api/streams']) {
      const unknownPath = subscribe(api, channelId, 'x', path);
      await expect(unknownPath.json()).resolves.toMatchObject({ error: { code: 'not_found' } });
      expect(unknownPath.status).toBe(404);
    }

    const duplicate = subscribe(api, channelId, 'events-1', '/api/events');
    expect(duplicate.status).toBe(409);
    await expect(duplicate.json()).resolves.toMatchObject({ error: { code: 'duplicate_subscription' } });

    const invalidTail = subscribe(api, channelId, 'x', '/api/topics/orders/tail?partition=abc');
    expect(invalidTail.status).toBe(400);
    expect(subscribe(api, channelId, '', '/api/events').status).toBe(400);
    expect(subscribe(api, channelId, 'x', '/elsewhere').status).toBe(400);
  });
});
