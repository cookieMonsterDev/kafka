import type { AddressInfo } from 'node:net';
import { describe, expect, it } from 'vitest';
import { createStudioServer } from '../create-server';
import { createSseReader, openStreamChannel } from '../create-stream-channel-client';
import { HttpError } from '../json';
import { requireParam, Router } from '../router';
import type { SseStream } from '../sse';
import { registerStream, StreamHub } from '../stream-hub';
import { registerStreamRoutes } from './streams';

interface StartedStream {
  readonly name: string;
  readonly stream: SseStream;
  readonly signal: AbortSignal;
}

/** A hub with two test sources: `/api/test/:name` hands each started stream to the test, `/api/test-reject` always rejects. */
function buildHub(started: StartedStream[]): { router: Router; hub: StreamHub } {
  const router = new Router();
  const hub = new StreamHub();
  registerStream(router, hub, '/api/test/:name', (params) => (stream, signal) => {
    started.push({ name: requireParam(params, 'name'), stream, signal });
  });
  registerStream(router, hub, '/api/test-reject', () => {
    throw new HttpError(400, 'bad_request', 'invalid test query', { issues: ['nope'] });
  });
  router.get('/api/plain', (_req, res) => {
    res.end();
  });
  registerStreamRoutes(router, hub);
  return { router, hub };
}

async function withServer<T>(
  router: Router,
  run: (baseUrl: string) => Promise<T>,
  options: { readOnly?: boolean } = {},
): Promise<T> {
  const server = createStudioServer({ router, readOnly: options.readOnly ?? false });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address() as AddressInfo;
  try {
    return await run(`http://127.0.0.1:${String(port)}`);
  } finally {
    server.closeAllConnections();
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }
}

function waitFor(condition: () => boolean, timeoutMs = 1000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  return new Promise((resolve, reject) => {
    const check = (): void => {
      if (condition()) resolve();
      else if (Date.now() > deadline) reject(new Error('waitFor: timed out'));
      else setTimeout(check, 5);
    };
    check();
  });
}

function startedAt(started: StartedStream[], index: number): StartedStream {
  const entry = started[index];
  if (entry === undefined) throw new Error(`no stream started at ${String(index)}`);
  return entry;
}

describe('registerStreamRoutes', () => {
  it('GET /api/streams opens a channel with a ready event carrying its id', async () => {
    const { router } = buildHub([]);

    await withServer(router, async (baseUrl) => {
      const res = await fetch(`${baseUrl}/api/streams`);
      expect(res.status).toBe(200);
      expect(res.headers.get('content-type')).toBe('text/event-stream');
      const events = createSseReader(res);
      const ready = await events.next();
      expect(ready).toEqual({ event: 'ready', data: { channelId: expect.stringMatching(/^[0-9a-f-]{36}$/) } });
      await events.cancel();
    });
  });

  it('wraps a subscription’s events in frame events and ends it when the source closes', async () => {
    const started: StartedStream[] = [];
    const { router } = buildHub(started);

    await withServer(router, async (baseUrl) => {
      const channel = await openStreamChannel(baseUrl);
      const res = await channel.subscribe('s1', '/api/test/orders?partition=1');
      expect(res.status).toBe(201);
      expect(await res.json()).toEqual({ id: 's1' });

      const stream = startedAt(started, 0);
      expect(stream.name).toBe('orders');
      stream.stream.send('message', { offset: 5n });
      expect(await channel.events.next()).toEqual({
        event: 'frame',
        data: { id: 's1', event: 'message', data: { offset: '5' } },
      });

      stream.stream.close();
      expect(await channel.events.next()).toEqual({ event: 'end', data: { id: 's1' } });
      expect(stream.signal.aborted).toBe(true);

      // An ended id is free again.
      expect((await channel.subscribe('s1', '/api/test/orders')).status).toBe(201);
      channel.disconnect();
    });
  });

  it('DELETE stops the subscription’s source and is idempotent', async () => {
    const started: StartedStream[] = [];
    const { router } = buildHub(started);

    await withServer(router, async (baseUrl) => {
      const channel = await openStreamChannel(baseUrl);
      await channel.subscribe('s1', '/api/test/a');
      await channel.subscribe('s2', '/api/test/b');

      const res = await channel.unsubscribe('s1');
      expect(res.status).toBe(200);
      expect(await res.json()).toEqual({ ok: true });
      expect(startedAt(started, 0).signal.aborted).toBe(true);
      expect(startedAt(started, 1).signal.aborted).toBe(false);

      // Frames after unsubscribing are dropped; the other subscription keeps flowing.
      startedAt(started, 0).stream.send('message', 'late');
      startedAt(started, 1).stream.send('message', 'b');
      expect(await channel.events.next()).toEqual({ event: 'frame', data: { id: 's2', event: 'message', data: 'b' } });

      expect((await channel.unsubscribe('s1')).status).toBe(200);
      expect((await fetch(`${baseUrl}/api/streams/missing/subscriptions/s1`, { method: 'DELETE' })).status).toBe(200);
      channel.disconnect();
    });
  });

  it('closes every subscription and forgets the channel when its connection closes', async () => {
    const started: StartedStream[] = [];
    const { router } = buildHub(started);

    await withServer(router, async (baseUrl) => {
      const channel = await openStreamChannel(baseUrl);
      await channel.subscribe('s1', '/api/test/a');
      await channel.subscribe('s2', '/api/test/b');

      channel.disconnect();
      await waitFor(() => started.every((stream) => stream.signal.aborted));

      const res = await channel.subscribe('s3', '/api/test/c');
      expect(res.status).toBe(404);
      expect(await res.json()).toEqual({
        error: { code: 'unknown_channel', message: `unknown stream channel "${channel.channelId}"` },
      });
    });
  });

  it('dispose closes open channels', async () => {
    const started: StartedStream[] = [];
    const { router, hub } = buildHub(started);

    await withServer(router, async (baseUrl) => {
      const channel = await openStreamChannel(baseUrl);
      await channel.subscribe('s1', '/api/test/a');

      hub.dispose();
      expect(await channel.events.next()).toBeUndefined();
      expect(startedAt(started, 0).signal.aborted).toBe(true);
    });
  });

  it('rejects an unknown channel, an invalid body, a non-stream path, and a duplicate id', async () => {
    const started: StartedStream[] = [];
    const { router } = buildHub(started);

    await withServer(router, async (baseUrl) => {
      const unknown = await fetch(`${baseUrl}/api/streams/missing/subscriptions`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ id: 's1', path: '/api/test/a' }),
      });
      expect(unknown.status).toBe(404);
      expect(((await unknown.json()) as { error: { code: string } }).error.code).toBe('unknown_channel');

      const channel = await openStreamChannel(baseUrl);
      const invalid = await channel.subscribe('', '/not-api');
      expect(invalid.status).toBe(400);
      expect(((await invalid.json()) as { error: { code: string } }).error.code).toBe('bad_request');

      const plain = await channel.subscribe('s1', '/api/plain');
      expect(plain.status).toBe(404);
      expect(((await plain.json()) as { error: { code: string } }).error.code).toBe('not_found');

      expect((await channel.subscribe('s1', '/api/test/a')).status).toBe(201);
      const duplicate = await channel.subscribe('s1', '/api/test/b');
      expect(duplicate.status).toBe(409);
      expect(((await duplicate.json()) as { error: { code: string } }).error.code).toBe('duplicate_subscription');
      expect(started).toHaveLength(1);
      channel.disconnect();
    });
  });

  it('answers a source rejection exactly as the direct GET route does', async () => {
    const { router } = buildHub([]);

    await withServer(router, async (baseUrl) => {
      const direct = await fetch(`${baseUrl}/api/test-reject`);
      const channel = await openStreamChannel(baseUrl);
      const subscribed = await channel.subscribe('s1', '/api/test-reject');

      expect(direct.status).toBe(400);
      expect(subscribed.status).toBe(400);
      const body = { error: { code: 'bad_request', message: 'invalid test query', details: { issues: ['nope'] } } };
      expect(await direct.json()).toEqual(body);
      expect(await subscribed.json()).toEqual(body);

      // A rejected id is not left reserved.
      expect((await channel.subscribe('s1', '/api/test/a')).status).toBe(201);
      channel.disconnect();
    });
  });

  it('caps subscriptions per channel', async () => {
    const started: StartedStream[] = [];
    const { router } = buildHub(started);

    await withServer(router, async (baseUrl) => {
      const channel = await openStreamChannel(baseUrl);
      for (let index = 0; index < 64; index += 1) {
        expect((await channel.subscribe(`s${String(index)}`, '/api/test/a')).status).toBe(201);
      }
      const over = await channel.subscribe('s64', '/api/test/a');
      expect(over.status).toBe(429);
      expect(((await over.json()) as { error: { code: string } }).error.code).toBe('subscription_limit');
      channel.disconnect();
    });
  });

  it('keeps subscribing and unsubscribing available in read-only mode', async () => {
    const { router } = buildHub([]);

    await withServer(
      router,
      async (baseUrl) => {
        const channel = await openStreamChannel(baseUrl);
        expect((await channel.subscribe('s1', '/api/test/a')).status).toBe(201);
        expect((await channel.unsubscribe('s1')).status).toBe(200);
        channel.disconnect();
      },
      { readOnly: true },
    );
  });
});
