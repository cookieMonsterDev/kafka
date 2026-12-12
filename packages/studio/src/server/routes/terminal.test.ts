import type { AddressInfo } from 'node:net';
import { describe, expect, it } from 'vitest';
import { createStudioServer } from '../create-server';
import { openStreamChannel } from '../create-stream-channel-client';
import { AdminPool } from '../kafka/admin-pool';
import { ProducerPool } from '../kafka/produce';
import { StudioEventBus } from '../kafka/events';
import { Router } from '../router';
import { StreamHub } from '../stream-hub';
import { registerStreamRoutes } from './streams';
import { registerTerminalRoutes } from './terminal';

async function withTerminal(run: (url: string, changeProfile: () => void) => Promise<void>) {
  let profile: string | null = null;
  const router = new Router();
  const streams = new StreamHub();
  registerStreamRoutes(router, streams);
  const terminal = registerTerminalRoutes(router, {
    connection: { path: null, fileConfig: null, env: {}, profiles: {} },
    readOnly: true,
    pool: new AdminPool(() => {
      throw new Error('No Kafka access expected');
    }),
    producers: new ProducerPool(() => {
      throw new Error('No producer expected');
    }),
    consumerFactory: () => {
      throw new Error('No consumer expected');
    },
    events: new StudioEventBus(),
    streams,
    getActiveProfile: () => profile,
  });
  const server = createStudioServer({ router, readOnly: true });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address() as AddressInfo;
  try {
    await run(`http://127.0.0.1:${String(port)}`, () => {
      profile = 'other';
    });
  } finally {
    terminal.dispose();
    server.closeAllConnections();
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }
}
const post = (url: string, body?: unknown) =>
  fetch(url, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: body === undefined ? undefined : JSON.stringify(body),
  });

describe('terminal session HTTP routes', () => {
  it('keeps shell controls available in read-only mode and validates input', async () => {
    await withTerminal(async (url) => {
      const created = await post(`${url}/api/terminal/sessions`);
      expect(created.status).toBe(201);
      const session = (await created.json()) as { id: string; readOnly: boolean };
      expect(session.readOnly).toBe(true);
      expect((await post(`${url}/api/terminal/sessions/${session.id}/resize`, { columns: 40 })).status).toBe(200);
      expect((await post(`${url}/api/terminal/sessions/${session.id}/resize`, { columns: 0 })).status).toBe(400);
      expect((await post(`${url}/api/terminal/sessions/${session.id}/input`, { data: 'x'.repeat(8193) })).status).toBe(
        400,
      );
      expect((await fetch(`${url}/api/terminal/sessions/${session.id}`, { method: 'DELETE' })).status).toBe(200);
      expect((await post(`${url}/api/terminal/sessions/${session.id}/input`, { data: 'help\r' })).status).toBe(404);
    });
  });

  it('streams native CLI output and rejects input after a profile change', async () => {
    await withTerminal(async (url, changeProfile) => {
      const response = await post(`${url}/api/terminal/sessions`);
      const { id } = (await response.json()) as { id: string };
      const controller = new AbortController();
      const events = await fetch(`${url}/api/terminal/sessions/${id}/events`, { signal: controller.signal });
      const reader = events.body?.getReader() as ReadableStreamDefaultReader<Uint8Array> | undefined;
      if (reader === undefined) throw new Error('Missing terminal event stream');
      expect((await post(`${url}/api/terminal/sessions/${id}/input`, { data: 'help\r' })).status).toBe(200);
      let output = '';
      const timeout = setTimeout(() => controller.abort(), 3000);
      try {
        while (!output.includes('Usage:')) {
          const chunk = await reader.read();
          if (chunk.done) break;
          output += new TextDecoder().decode(chunk.value);
        }
        expect(output).toContain('Usage:');
        expect(output).toContain('event: output');
      } finally {
        clearTimeout(timeout);
        controller.abort();
      }
      changeProfile();
      expect((await post(`${url}/api/terminal/sessions/${id}/input`, { data: 'topic list\r' })).status).toBe(409);
    });
  });

  it('serves terminal output on a stream channel and ends the subscription when the session exits', async () => {
    await withTerminal(async (url) => {
      const { id } = (await (await post(`${url}/api/terminal/sessions`)).json()) as { id: string };
      const channel = await openStreamChannel(url);
      expect((await channel.subscribe('term', `/api/terminal/sessions/${id}/events`)).status).toBe(201);

      const replay = await channel.events.next();
      expect(replay).toMatchObject({ event: 'frame', data: { id: 'term', event: 'output' } });

      await fetch(`${url}/api/terminal/sessions/${id}`, { method: 'DELETE' });
      const rest = [];
      for (let event = await channel.events.next(); event !== undefined; event = await channel.events.next()) {
        rest.push(event);
        if (event.event === 'end') break;
      }
      // The banner and prompt can still arrive as output after the replay on a busy machine.
      const closing = rest.slice(-3);
      for (const earlier of rest.slice(0, -3)) {
        expect(earlier).toMatchObject({ event: 'frame', data: { id: 'term', event: 'output' } });
      }
      expect(closing).toEqual([
        { event: 'frame', data: { id: 'term', event: 'output', data: { data: '\r\nSession closed.\r\n' } } },
        { event: 'frame', data: { id: 'term', event: 'exit', data: {} } },
        { event: 'end', data: { id: 'term' } },
      ]);
      channel.disconnect();
    });
  });

  it('rejects a stream channel subscription to an ended session like the direct route', async () => {
    await withTerminal(async (url) => {
      const direct = await fetch(`${url}/api/terminal/sessions/missing/events`);
      const channel = await openStreamChannel(url);
      const subscribed = await channel.subscribe('term', '/api/terminal/sessions/missing/events');

      const body = { error: { code: 'session_closed', message: 'Terminal session has ended.' } };
      expect(direct.status).toBe(404);
      expect(subscribed.status).toBe(404);
      expect(await direct.json()).toEqual(body);
      expect(await subscribed.json()).toEqual(body);
      channel.disconnect();
    });
  });
});
