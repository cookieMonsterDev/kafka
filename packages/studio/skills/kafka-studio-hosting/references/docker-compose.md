# Docker Compose for Kafka Studio

Run Studio in a container next to a Kafka broker with a mapped host port, a mounted secret file,
and a `/healthz` healthcheck.

First generate a token file (keep it out of git):

```sh
openssl rand -hex 32 > studio-token.txt
chmod 600 studio-token.txt
```

## `compose.yml`

```yaml
services:
  kafka:
    image: apache/kafka:4.1.0
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1

  kafka-studio:
    image: node:24-slim
    depends_on:
      - kafka
    # Pin the version (or bake it into an image) so restarts do not fetch floating versions.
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

Open `http://localhost:8080/` and sign in with the contents of `studio-token.txt` (or visit
`http://localhost:8080/#token=<value>`). Reloads, new tabs, and container restarts with the same
token file keep the `HttpOnly` session cookie working.
