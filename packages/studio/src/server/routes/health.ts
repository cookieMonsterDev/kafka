import { sendJson } from '../create-server';
import type { Router } from '../router';

export interface HealthContext {
  readonly version: string;
  readonly readOnly: boolean;
  readonly host: string;
  readonly port: number;
  readonly startedAt: Date;
}

/**
 * `GET /healthz` for unauthenticated container and Kubernetes liveness/readiness probes (no token,
 * no Host check, no version/cluster metadata), `GET /api/health` for authenticated scripted/UI
 * monitoring, and `GET /__studio_runtime.json` for the SPA itself. `no-store` because none of
 * these should ever be served from a cache.
 */
export function registerHealthRoutes(router: Router, context: HealthContext): void {
  router.get('/healthz', (_req, res) => {
    res.setHeader('cache-control', 'no-store');
    sendJson(res, 200, { status: 'ok' });
  });

  router.get('/api/health', (_req, res) => {
    sendJson(res, 200, {
      status: 'ok',
      version: context.version,
      readOnly: context.readOnly,
      uptimeSeconds: Math.floor((Date.now() - context.startedAt.getTime()) / 1000),
    });
  });

  router.get('/__studio_runtime.json', (_req, res) => {
    res.setHeader('cache-control', 'no-store');
    sendJson(res, 200, {
      version: context.version,
      readOnly: context.readOnly,
      host: context.host,
      port: context.port,
    });
  });
}
