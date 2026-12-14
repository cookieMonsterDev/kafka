# Caddy reverse proxy for Kafka Studio

Caddy terminates TLS automatically and preserves `Host` and `Origin` by default. Set
`flush_interval -1` so SSE live streams flush immediately without buffering.

## Root domain (`https://kafka.example.com`)

```caddyfile
kafka.example.com {
  reverse_proxy 127.0.0.1:5757 {
    flush_interval -1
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

Use `handle` (not `handle_path`) so the `/kafka/` prefix stays intact for Studio's `--base-path`:

```caddyfile
tools.example.com {
  redir /kafka /kafka/ 302

  handle /kafka/* {
    reverse_proxy 127.0.0.1:5757 {
      flush_interval -1
    }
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

## Delegated auth (`--auth proxy`)

When using `forward_auth` (for example Authelia or oauth2-proxy), copy only the verified identity
header so clients cannot forge it:

```caddyfile
kafka.example.com {
  forward_auth 127.0.0.1:9091 {
    uri /api/authz/forward-auth
    copy_headers Remote-User
  }
  reverse_proxy 127.0.0.1:5757 {
    flush_interval -1
  }
}
```

Start Studio with `KAFKA_STUDIO_AUTH=proxy` and `KAFKA_STUDIO_USER_HEADER=Remote-User`.
