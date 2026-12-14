# nginx reverse proxy for Kafka Studio

Preserve `Host` and `Origin` (never rewrite `Origin` to the upstream), disable buffering so SSE
streams flush immediately, and raise `proxy_read_timeout` so long-lived streams stay open.

## Root domain (`https://kafka.example.com`)

```nginx
server {
  listen 443 ssl;
  http2 on;
  server_name kafka.example.com;

  # ssl_certificate / ssl_certificate_key ...

  location / {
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

Start Studio:

```sh
KAFKA_BROKERS=broker-1:9092 \
KAFKA_STUDIO_HOST=127.0.0.1 \
KAFKA_STUDIO_PORT=5757 \
KAFKA_STUDIO_PUBLIC_URL=https://kafka.example.com \
KAFKA_STUDIO_TOKEN_FILE=/etc/kafka-studio/token \
KAFKA_STUDIO_READ_ONLY=true \
kafka-studio --no-browser
```

## Subpath on a shared domain (`https://tools.example.com/kafka/`)

Keep `proxy_pass http://127.0.0.1:5757;` **without** a trailing slash so nginx forwards the
`/kafka/...` prefix unchanged to Studio:

```nginx
server {
  listen 443 ssl;
  http2 on;
  server_name tools.example.com;

  # ssl_certificate / ssl_certificate_key ...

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

Start Studio:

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

## With `auth_request` / oauth2-proxy (`--auth proxy`)

When delegating auth to oauth2-proxy, strip any client-supplied user header and set it from the
auth subrequest:

```nginx
location / {
  auth_request /oauth2/auth;
  auth_request_set $auth_user $upstream_http_x_auth_request_email;

  proxy_pass http://127.0.0.1:5757;
  proxy_http_version 1.1;
  proxy_set_header Host $http_host;
  proxy_set_header X-Forwarded-User $auth_user;
  proxy_set_header Connection "";
  proxy_buffering off;
  proxy_cache off;
  proxy_read_timeout 3600s;
}
```

Start Studio with `KAFKA_STUDIO_AUTH=proxy` and `KAFKA_STUDIO_USER_HEADER=X-Forwarded-User`.
