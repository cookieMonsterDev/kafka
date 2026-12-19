---
name: kafka-studio-hosting
description: >
  Use when running @cookiemonsterdev/kafka-studio beyond localhost: over SSH or kubectl
  port-forward tunnels, in Docker or Compose, in Kubernetes with /healthz probes, in GitHub
  Codespaces or Dev Containers, behind an HTTPS reverse proxy (nginx, Caddy, oauth2-proxy,
  Pomerium, Cloudflare Access) with --public-url or --auth proxy, or under a path prefix with
  --base-path.
metadata:
  purpose: >-
    Configures Kafka Studio for tunnels, containers, Kubernetes, cloud dev environments, and
    reverse proxies without breaking Host/Origin protection, leaking tokens, or losing sessions on
    restart.
  type: lifecycle
  library: '@cookiemonsterdev/kafka-studio'
  library_version: '1.5.1'
requires:
  - kafka-studio
sources:
  - 'cookieMonsterDev/kafka:packages/docs/src/content/docs/studio/guides/running-on-a-server.md'
  - 'cookieMonsterDev/kafka:packages/docs/src/content/docs/studio/start/installation.md'
  - 'cookieMonsterDev/kafka:packages/studio/src/server/auth.ts'
  - 'cookieMonsterDev/kafka:packages/studio/src/args.ts'
  - 'cookieMonsterDev/kafka:packages/studio/src/server/studio-config.ts'
---

# kafka-studio hosting

This skill builds on `kafka-studio`. Use it whenever Studio is reached over a tunnel, container
port mapping, cloud dev environment, reverse proxy, or subpath rather than plain `127.0.0.1`.

## Setup

Pick the deployment shape first. Precedence is **CLI flags > `KAFKA_STUDIO_*` env vars >
`studio.*` in `kafka.config.*`**. Cluster connection settings still come from `KAFKA_BROKERS` or
`KAFKA_CONFIG`.

| Setup                                   | Bind / port           | Required flags or env vars                                                                                                                | Auth & notes                                                                                                            |
| --------------------------------------- | --------------------- | ----------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------- |
| Local laptop                            | `127.0.0.1` (default) | None                                                                                                                                      | Random token in `#token=…` hash; see `kafka-studio`                                                                     |
| Tunnel (same local port)                | `127.0.0.1:5757`      | `--port 5757 --no-browser`                                                                                                                | `ssh -L 5757:127.0.0.1:5757` works without `--public-url`                                                               |
| Tunnel (different local port)           | `127.0.0.1:5757`      | `--port 5757 --no-browser --public-url http://localhost:15790`                                                                            | Repeatable `--public-url` for multiple local ports                                                                      |
| Docker / Compose                        | `0.0.0.0:5757`        | `KAFKA_STUDIO_HOST=0.0.0.0`, `KAFKA_STUDIO_PORT=5757`, `KAFKA_STUDIO_PUBLIC_URL=http://localhost:8080`, `--no-browser`                    | Mount token via `KAFKA_STUDIO_TOKEN_FILE` (or `KAFKA_STUDIO_TOKEN`); probe `GET /healthz`                               |
| Kubernetes                              | `0.0.0.0:5757`        | `KAFKA_STUDIO_HOST=0.0.0.0`, `KAFKA_STUDIO_PORT=5757`, `KAFKA_STUDIO_PUBLIC_URL=https://kafka.example.com`, `KAFKA_STUDIO_READ_ONLY=true` | Mount token from a Secret (`KAFKA_STUDIO_TOKEN_FILE`); probe `/healthz`                                                 |
| Cloud dev (Codespaces / Dev Containers) | `127.0.0.1:5757`      | `--port 5757 --no-browser --public-url https://<name>-5757.app.github.dev`                                                                | Accepts the forwarded HTTPS origin without rewriting headers                                                            |
| HTTPS reverse proxy (token)             | `127.0.0.1:5757`      | `--public-url https://kafka.example.com --token-file /etc/kafka-studio/token --read-only --no-browser`                                    | Preserve `Host` and `Origin`; disable SSE buffering                                                                     |
| HTTPS reverse proxy (`--auth proxy`)    | `127.0.0.1:5757`      | `--public-url https://kafka.example.com --auth proxy --user-header X-Forwarded-User --read-only --no-browser`                             | Proxy must authenticate users and strip spoofed user headers; Studio logs mutating writes to stderr                     |
| Shared domain path prefix               | `127.0.0.1:5757`      | `--public-url https://tools.example.com/kafka/ --base-path /kafka/`                                                                       | `--public-url` path also sets `--base-path` automatically; preserve `/kafka/` (no trailing slash on nginx `proxy_pass`) |

## Core Patterns

### SSH tunnel on a different local port

```sh
# Remote host next to the Kafka cluster
KAFKA_BROKERS=broker-1:9092 kafka-studio \
  --port 5757 \
  --no-browser \
  --public-url http://localhost:15790

# Laptop
ssh -L 15790:127.0.0.1:5757 bastion
```

### Docker Compose next to a broker

Use `KAFKA_STUDIO_HOST=0.0.0.0`, `KAFKA_STUDIO_PUBLIC_URL`, a Docker secret mounted to
`KAFKA_STUDIO_TOKEN_FILE`, `KAFKA_STUDIO_READ_ONLY=true`, and a `/healthz` healthcheck. Full
manifest: [Docker Compose reference](references/docker-compose.md).

### Kubernetes Deployment with `/healthz` probes

Mount the session token from a Kubernetes Secret as a file (`KAFKA_STUDIO_TOKEN_FILE`), set
`KAFKA_STUDIO_PUBLIC_URL` to the Ingress HTTPS URL, set `KAFKA_STUDIO_READ_ONLY=true` for shared
access, and point both `livenessProbe` and `readinessProbe` at `GET /healthz`. Full manifest:
[Kubernetes reference](references/kubernetes.md).

### Cloud dev environments (Codespaces, Dev Containers, Gitpod)

```sh
KAFKA_BROKERS=localhost:9092 kafka-studio \
  --port 5757 \
  --no-browser \
  --public-url "https://${CODESPACE_NAME}-5757.${GITHUB_CODESPACES_PORT_FORWARDING_DOMAIN}"
```

### Reverse proxies and path prefixes

Preserve `Host` and `Origin`, turn off buffering for SSE streams, and pass `--public-url` (plus
`--base-path /kafka/` for a subpath). For oauth2-proxy, Pomerium, or Cloudflare Access, add
`--auth proxy` and `--user-header <header>`. Full configs:
[nginx reference](references/nginx.md) and [Caddy reference](references/caddy.md).

## Common Mistakes

- **CRITICAL — Exposing a shared instance without `--read-only` or an auth proxy.** Studio can
  create/delete topics, produce messages, and reset consumer group offsets. Always set `--read-only`
  (or `KAFKA_STUDIO_READ_ONLY=true`) unless operators explicitly need write access, and place shared
  deployments behind TLS and authentication.
- **CRITICAL — Rewriting `Origin` in the reverse proxy.** Rewriting `Origin` to the upstream turns
  off Studio's cross-origin protection. Preserve `Host` and `Origin` and configure `--public-url`
  instead.
- **CRITICAL — Putting the session token in logs, command lines, or container images.** Pass
  `--token-file` / `KAFKA_STUDIO_TOKEN_FILE` from a Secret (or `KAFKA_STUDIO_TOKEN` from a secret
  manager). Studio never prints a configured token to stdout, and browser sessions use an `HttpOnly`
  cookie rather than `?token=` query params.
- **HIGH — Hosting Studio on an unpatched Node.js.** Run a reachable instance on Node.js 24.24.0+ or
  26.15.1+ (December 2026 TLS, HTTP/2, and `JSON.parse` fixes). Floating tags such as
  `node:24-slim` pick up a patch only after a fresh pull and a recreated container.
- **HIGH — Tunneling or port-mapping to a different local port without `--public-url`.**
  `ssh -L 15790:127.0.0.1:5757` or `docker -p 8080:5757` returns `403 forbidden_origin` unless
  `--public-url http://localhost:15790` (or `http://localhost:8080`) is configured.
- **HIGH — Probing `/api/health` instead of `/healthz`.** `/api/health` requires auth and enforces
  the `Host` allowlist, so Kubernetes probes get `401` or `403`. Always probe `GET /healthz`, which
  returns `{"status":"ok"}` with no auth or `Host` check (even at root when `--base-path` is set).
- **HIGH — Serving under a subpath without `--base-path` (or stripping the prefix in `proxy_pass`).**
  Include the prefix in `--base-path` / `--public-url` and forward the full prefixed path to Studio.

## Completion

Verify every deployed instance before handing it off:

1. `curl -sf http://127.0.0.1:5757/healthz` returns `200` with `{"status":"ok"}`.
2. Through the public URL, confirm both a read and a POST with `Origin` succeed (for token mode,
   first exchange the token via `POST <public-url>/api/auth/session` with
   `-H "x-kafka-studio-token: <token>" -c cookies.txt`, then send `GET <public-url>/api/topics` and
   `POST <public-url>/api/profiles/active` — allowed even in `--read-only` mode — with
   `-b cookies.txt -H "Origin: <public-origin>"`).
3. Restart Studio with the same `--token-file` / `KAFKA_STUDIO_TOKEN` (or `--auth proxy`) and
   confirm the existing browser session cookie still works without re-entering the token.
4. Inspect the reverse proxy access log after opening a live message tail or board stream and
   confirm no session token appears in any URL or query string.

## References

- [nginx reverse proxy and subpath config](references/nginx.md)
- [Caddy reverse proxy and subpath config](references/caddy.md)
- [Kubernetes Deployment, Service, Secret, and Ingress](references/kubernetes.md)
- [Docker Compose next to a Kafka broker](references/docker-compose.md)
- Hosting guide: https://cookiemonsterdev.github.io/kafka/docs/studio/guides/running-on-a-server/
