---
title: Run Studio on a server
description: Run Kafka Studio through tunnels, in Docker or Kubernetes, in cloud dev environments, and behind HTTPS reverse proxies or path prefixes
order: 3
section: guides
---

By default, Studio binds `127.0.0.1`, generates a fresh session token on startup, and opens your
browser. That default stays unchanged for local use. When you run Studio next to a Kafka cluster —
over an SSH tunnel, in Docker or Kubernetes, in a cloud dev environment, or behind a shared HTTPS
reverse proxy — configure its public URL, token persistence or proxy auth, and path prefix
explicitly.

> **Shared clusters:** pass `--read-only` (or `KAFKA_STUDIO_READ_ONLY=true`) on any shared or
> production instance unless operators specifically need to create topics, produce messages, or
> reset consumer group offsets from the UI. Read-only mode is enforced on the server.

> **Patched Node.js:** a Studio that other machines can reach should run on Node.js 24.24.0 or
> later, or 26.15.1 or later. These releases fix the
> [December 2026 Node.js vulnerabilities](https://nodejs.org/en/blog/vulnerability/december-2026-security-releases)
> in TLS, HTTP/2, and
> [`JSON.parse`](https://nodejs.org/en/blog/vulnerability/december-2026-json-parse-vulnerability).
> A floating image tag such as `node:24-slim`, used in the examples below, gets a patch only after
> the image is pulled again and the container is recreated, so do both after each Node.js security
> release.

## Configuration and precedence

Every hosting setting can be passed as a CLI flag, an environment variable, or a `studio` key in
`kafka.config.*`. Precedence is **flags first, then environment variables, then the config file**:

| Setting           | CLI flag                          | Environment variable                                                        | `kafka.config.*` (`studio.*`)        | Default                      |
| ----------------- | --------------------------------- | --------------------------------------------------------------------------- | ------------------------------------ | ---------------------------- |
| Bind address      | `--host <address>`                | `KAFKA_STUDIO_HOST`                                                         | `studio.host`                        | `127.0.0.1`                  |
| Listen port       | `-p, --port <number>`             | `KAFKA_STUDIO_PORT`                                                         | `studio.port`                        | first free in `5757`–`5807`  |
| Public URL(s)     | `--public-url <url>` (repeatable) | `KAFKA_STUDIO_PUBLIC_URL` (comma-separated)                                 | `studio.publicUrl` (string or array) | none (bind address)          |
| Path prefix       | `--base-path <path>`              | `KAFKA_STUDIO_BASE_PATH`                                                    | `studio.basePath`                    | `/` (or `--public-url` path) |
| Auth mode         | `--auth <token\|proxy>`           | `KAFKA_STUDIO_AUTH`                                                         | `studio.auth`                        | `token`                      |
| Proxy user header | `--user-header <name>`            | `KAFKA_STUDIO_USER_HEADER`                                                  | `studio.userHeader`                  | none                         |
| Session token     | `--token-file <path>`             | `KAFKA_STUDIO_TOKEN_FILE`, `KAFKA_STUDIO_TOKEN` (file wins if both are set) | _(not supported in config files)_    | random per process           |
| Read-only mode    | `--read-only`                     | `KAFKA_STUDIO_READ_ONLY`                                                    | `studio.readOnly`                    | `false`                      |

The Kafka cluster connection itself continues to come from `KAFKA_BROKERS` or `KAFKA_CONFIG`
(see [Running it against a broker](../local-development/)).

## Sessions, cookies, and restarts

When the browser opens a `#token=…` URL or submits a configured token on the sign-in screen, Studio
exchanges it once over `POST /api/auth/session` for an `HttpOnly; SameSite=Strict` session cookie
(`Secure` whenever the matched `--public-url` uses `https:`).

- **Reloads and new tabs keep working** because the browser attaches the cookie automatically to
  API requests and live SSE streams.
- **No token in proxy access logs.** Live streams use the cookie instead of a `?token=` query
  parameter, and configured tokens (`--token-file` or `KAFKA_STUDIO_TOKEN`) are never printed to
  stdout on startup.
- **Sessions survive restarts** when you supply a stable token via `--token-file` or
  `KAFKA_STUDIO_TOKEN`: the cookie value is derived deterministically from the configured token, so
  redeploying Studio with the same secret does not sign everyone out.

## Tunnels (`ssh -L`, `kubectl port-forward`, bastions)

A TCP tunnel forwards traffic without changing `Host` or `Origin` headers.

- **Same local port** (for example `ssh -L 5757:127.0.0.1:5757 bastion`): works out of the box
  with Studio bound to `127.0.0.1:5757`, because the browser sends `Host: localhost:5757`.
- **Different local port** (for example `ssh -L 15790:127.0.0.1:5757 bastion` or
  `kubectl port-forward deploy/kafka-studio 8080:5757`): pass `--public-url` for the local URL your
  browser opens:

```sh
# On the bastion or remote host
KAFKA_BROKERS=broker-1:9092 kafka-studio \
  --port 5757 \
  --no-browser \
  --public-url http://localhost:15790
```

Then forward the port from your laptop and open the printed URL:

```sh
ssh -L 15790:127.0.0.1:5757 bastion
```

Pass `--public-url` more than once if you connect from several local ports or both a tunnel and an
internal hostname.

## Docker and Compose

Inside a container, Studio must bind `0.0.0.0`, disable browser launch (`--no-browser` or
`BROWSER=none`), and receive the public URL browsers actually visit (for example a mapped host port
or a reverse proxy domain). Setting `--public-url` (or `KAFKA_STUDIO_PUBLIC_URL`) locks the
`Host`/`Origin` allowlist to that URL and suppresses the raw `0.0.0.0` bind warning.

```yaml
services:
  kafka-studio:
    image: node:24-slim
    # Pin the version (or install it in a custom image) so container starts do not fetch floating versions.
    command: ['npx', '--yes', '@cookiemonsterdev/kafka-studio@1.5.1', '--no-browser']
    ports:
      - '8080:5757'
    environment:
      KAFKA_BROKERS: kafka:9092
      KAFKA_STUDIO_HOST: 0.0.0.0
      KAFKA_STUDIO_PORT: '5757'
      KAFKA_STUDIO_PUBLIC_URL: http://localhost:8080
      KAFKA_STUDIO_READ_ONLY: 'true'
      KAFKA_STUDIO_TOKEN_FILE: /run/secrets/studio_token
    secrets:
      - studio_token
    healthcheck:
      test: ['CMD', 'node', '-e', "fetch('http://127.0.0.1:5757/healthz').then(r => process.exit(r.ok ? 0 : 1))"]
      interval: 15s
      timeout: 3s
      retries: 3

secrets:
  studio_token:
    file: ./studio-token.txt
```

Mount the token via a secret file (`KAFKA_STUDIO_TOKEN_FILE` / `--token-file`) or pass
`KAFKA_STUDIO_TOKEN` from your secret manager rather than baking it into an image or printing it to
logs.

## Kubernetes

Studio exposes `GET /healthz` for container and Kubernetes probes:

- Returns `200` with `{"status":"ok"}` and `Cache-Control: no-store`.
- Reveals no version, profile, or cluster details.
- Skips both token authentication and the `Host` allowlist check, and stays reachable at `/healthz`
  even when `--base-path` is set.

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: kafka-studio
spec:
  replicas: 1
  selector:
    matchLabels:
      app: kafka-studio
  template:
    metadata:
      labels:
        app: kafka-studio
    spec:
      containers:
        - name: studio
          image: node:24-slim
          # Pin the version (or bake it into an image) so pods do not require registry egress on start.
          command: ['npx', '--yes', '@cookiemonsterdev/kafka-studio@1.5.1', '--no-browser']
          ports:
            - containerPort: 5757
              name: http
          env:
            - name: KAFKA_BROKERS
              value: kafka-bootstrap.kafka.svc:9092
            - name: KAFKA_STUDIO_HOST
              value: 0.0.0.0
            - name: KAFKA_STUDIO_PORT
              value: '5757'
            - name: KAFKA_STUDIO_PUBLIC_URL
              value: https://kafka.example.com
            - name: KAFKA_STUDIO_READ_ONLY
              value: 'true'
            - name: KAFKA_STUDIO_TOKEN_FILE
              value: /var/run/secrets/kafka-studio/token
          volumeMounts:
            - name: studio-token
              mountPath: /var/run/secrets/kafka-studio
              readOnly: true
          livenessProbe:
            httpGet:
              path: /healthz
              port: http
          readinessProbe:
            httpGet:
              path: /healthz
              port: http
      volumes:
        - name: studio-token
          secret:
            secretName: kafka-studio-token
```

Do not probe `/api/health` in Kubernetes: it requires authentication and enforces the `Host`
allowlist.

## Cloud dev environments (Codespaces, Dev Containers, Gitpod)

Cloud dev environments terminate TLS and forward a local port to an HTTPS URL you do not control,
preserving the public `Host` and `Origin` headers. Pass that forwarded URL via `--public-url`:

```sh
# GitHub Codespaces example
KAFKA_BROKERS=localhost:9092 kafka-studio \
  --port 5757 \
  --no-browser \
  --public-url "https://${CODESPACE_NAME}-5757.${GITHUB_CODESPACES_PORT_FORWARDING_DOMAIN}"
```

For VS Code Remote or Dev Containers using a locally forwarded port, pass the forwarded origin such
as `--public-url http://localhost:5757` (or whichever port VS Code assigns).

## HTTPS reverse proxies (nginx and Caddy)

Studio does not terminate TLS itself; place it behind a TLS-terminating reverse proxy. Preserve the
original `Host` and `Origin` headers — **do not rewrite `Origin` to the upstream**, because
rewriting `Origin` disables Studio's cross-origin protection.

### Caddy (root domain)

Caddy preserves `Host` and `Origin` by default and flushes SSE streams automatically:

```caddyfile
kafka.example.com {
  reverse_proxy 127.0.0.1:5757 {
    flush_interval -1
  }
}
```

Run Studio with:

```sh
KAFKA_BROKERS=broker-1:9092 \
KAFKA_STUDIO_HOST=127.0.0.1 \
KAFKA_STUDIO_PORT=5757 \
KAFKA_STUDIO_PUBLIC_URL=https://kafka.example.com \
KAFKA_STUDIO_TOKEN_FILE=/etc/kafka-studio/token \
KAFKA_STUDIO_READ_ONLY=true \
kafka-studio --no-browser
```

### nginx (under a path prefix, `/kafka/`)

To serve Studio under a subpath on a shared domain, pass `--base-path /kafka/` (or include `/kafka/`
in `--public-url`, which sets the base path automatically). Studio builds its SPA with relative
assets, rewrites the HTML shell for deep links, prefixes API and SSE calls, and scopes the session
cookie to `Path=/kafka`.

Disable proxy buffering for SSE routes and preserve `Host`:

```nginx
server {
  listen 443 ssl;
  http2 on;
  server_name tools.example.com;

  location = /kafka {
    return 302 /kafka/;
  }

  location /kafka/ {
    proxy_pass http://127.0.0.1:5757;
    proxy_http_version 1.1;
    proxy_set_header Host $http_host;
    proxy_set_header Connection "";
    proxy_buffering off;
    proxy_cache off;
    proxy_read_timeout 3600s;
  }
}
```

Run Studio with:

```sh
KAFKA_BROKERS=broker-1:9092 \
KAFKA_STUDIO_HOST=127.0.0.1 \
KAFKA_STUDIO_PORT=5757 \
KAFKA_STUDIO_PUBLIC_URL=https://tools.example.com/kafka/ \
KAFKA_STUDIO_BASE_PATH=/kafka/ \
KAFKA_STUDIO_TOKEN_FILE=/etc/kafka-studio/token \
KAFKA_STUDIO_READ_ONLY=true \
kafka-studio --no-browser
```

Notice `proxy_pass http://127.0.0.1:5757;` has **no trailing slash**, so nginx forwards the full
`/kafka/...` path to Studio, matching `--base-path /kafka/`.

## Delegated auth with `--auth proxy`

If your team already authenticates users at the edge with oauth2-proxy, Pomerium, Cloudflare Access,
or Authelia, switch Studio to `--auth proxy`:

```sh
KAFKA_BROKERS=broker-1:9092 \
KAFKA_STUDIO_HOST=127.0.0.1 \
KAFKA_STUDIO_PORT=5757 \
KAFKA_STUDIO_PUBLIC_URL=https://kafka.example.com \
KAFKA_STUDIO_AUTH=proxy \
KAFKA_STUDIO_USER_HEADER=X-Forwarded-User \
KAFKA_STUDIO_READ_ONLY=true \
kafka-studio --no-browser
```

How `--auth proxy` behaves:

- **No session token** is generated or checked; the proxy is responsible for authentication.
- **`--public-url` is required** — Studio refuses to start in `--auth proxy` mode without it, so
  browser `Host` and `Origin` checks remain active.
- **Isolate Studio's port on the network.** `Host` and `Origin` checks protect browsers, not direct
  network clients that can reach Studio's port and forge headers. Bind `127.0.0.1` when the proxy
  runs on the same host, or restrict the port with a firewall / Kubernetes `NetworkPolicy` (Studio
  always warns on stderr when `--auth proxy` binds a non-loopback address). Configure your proxy to
  strip any client-supplied user header before setting its own.
- **User display and audit trail.** In `--auth proxy` mode, Studio logs every mutating API request
  to stderr (including rejected or failed mutations) with timestamp, quoted user (or `"anonymous"`
  when `--user-header` is omitted or absent), method, path, and HTTP status. When `--user-header` is
  set (for example `X-Forwarded-User`, `X-Auth-Request-Email`, or
  `Cf-Access-Authenticated-User-Email`), Studio also displays the signed-in user in the top bar.

Next: [API reference](../../reference/api/).
