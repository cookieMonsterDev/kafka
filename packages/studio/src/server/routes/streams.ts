import { STREAM_CHANNEL_PATH, streamSubscriptionSchema } from '../../shared/contracts/stream';
import { sendError, sendJson } from '../create-server';
import { readJsonBody } from '../json';
import { requireParam, type Router } from '../router';
import type { StreamHub } from '../stream-hub';

/**
 * `GET /api/streams` opens a stream channel; `POST .../:channelId/subscriptions` starts a stream
 * route on it and `DELETE .../:channelId/subscriptions/:id` stops one. Subscribing only reads, so
 * both stay available in `--read-only`.
 */
export function registerStreamRoutes(router: Router, hub: StreamHub): void {
  router.get(STREAM_CHANNEL_PATH, (req, res) => {
    hub.open(req, res);
  });

  router.post(
    `${STREAM_CHANNEL_PATH}/:channelId/subscriptions`,
    async (req, res, params) => {
      const parsed = streamSubscriptionSchema.safeParse(await readJsonBody(req));
      if (!parsed.success) {
        sendError(res, 400, 'bad_request', 'invalid stream subscription', { issues: parsed.error.issues });
        return;
      }
      await hub.subscribe(requireParam(params, 'channelId'), parsed.data);
      sendJson(res, 201, { id: parsed.data.id });
    },
    { allowInReadOnly: true },
  );

  router.delete(
    `${STREAM_CHANNEL_PATH}/:channelId/subscriptions/:id`,
    (_req, res, params) => {
      hub.unsubscribe(requireParam(params, 'channelId'), requireParam(params, 'id'));
      sendJson(res, 200, { ok: true });
    },
    { allowInReadOnly: true },
  );
}
