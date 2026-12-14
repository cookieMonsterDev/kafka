---
title: API reference
description: The studio server's HTTP surface, its response envelope, and its security model
order: 1
section: reference
---

The studio's browser UI talks to its own `node:http` server over plain REST, plus Server-Sent
Events for the live streams (message tail, burst progress, the activity firehose, terminal output).
The browser reads every live stream through one [stream channel](#stream-channel). Every
response is `application/json`, with `bigint` offsets serialized as decimal strings. Errors use real
HTTP status codes and one envelope:

```json
{ "error": { "code": "unknown_topic", "message": "topic \"orders\" not found" } }
```

A mutating route additionally returns `403` with `{ "error": { "code": "read_only", ... } }` when
the server was started with `--read-only`.

When the broker refuses `DELETE /api/groups/:id`, the message names the group and the broker's
reason: `404 unknown_group` for an unknown group, `409 group_not_empty` while it has members, and
`500 internal_error` otherwise. On Kafka 4.4+ the reason can be the broker's own message; see
[compatibility](../../../core/reference/compatibility/).

## Routes

| Method   | Path                                            | What it does                                                 |
| -------- | ----------------------------------------------- | ------------------------------------------------------------ |
| `GET`    | `/api/health`                                   | Version, read-only flag, host/port                           |
| `GET`    | `/api/profiles`                                 | Configured `cli.profiles`, credentials redacted              |
| `POST`   | `/api/profiles/active`                          | Switch the active connection profile                         |
| `GET`    | `/api/cluster`                                  | Connection status                                            |
| `GET`    | `/api/cluster/log-dirs`                         | Every broker's log dirs: volume usage and cordoning          |
| `GET`    | `/api/cluster/api-versions`                     | Every broker's API versions and the version Studio uses      |
| `GET`    | `/api/topics`                                   | List topics with partition/replication counts                |
| `POST`   | `/api/topics`                                   | Create a topic                                               |
| `GET`    | `/api/topics/:name`                             | Partitions, ISR, offsets, size, configs                      |
| `PATCH`  | `/api/topics/:name/configs`                     | Set/unset topic configs                                      |
| `POST`   | `/api/topics/:name/partitions`                  | Raise the partition count                                    |
| `DELETE` | `/api/topics/:name`                             | Delete a topic                                               |
| `POST`   | `/api/topics/:name/records/delete`              | Delete records before a given offset per partition           |
| `POST`   | `/api/topics/:name/offsets/by-time`             | Resolve offsets at or after a timestamp (read-only)          |
| `GET`    | `/api/topics/:name/messages`                    | A bounded page read (seek + limit)                           |
| `GET`    | `/api/topics/:name/tail`                        | **SSE** — live messages as they arrive                       |
| `POST`   | `/api/produce`                                  | Send one or more messages, waiting for acknowledgment        |
| `POST`   | `/api/produce/burst`                            | Start a rate-limited burst; returns a `jobId`                |
| `GET`    | `/api/produce/burst/:jobId`                     | **SSE** — burst progress                                     |
| `DELETE` | `/api/produce/burst/:jobId`                     | Cancel a running burst                                       |
| `GET`    | `/api/groups`, `/api/share-groups`              | List consumer groups / share groups (KIP-932)                |
| `GET`    | `/api/groups/:id`                               | Members and per-partition lag                                |
| `POST`   | `/api/groups/:id/offsets/reset`                 | Reset committed offsets (earliest/latest/timestamp/explicit) |
| `DELETE` | `/api/groups/:id/offsets`                       | Delete committed offsets for given topic partitions          |
| `POST`   | `/api/groups/:id/members/remove`                | Remove members from a group                                  |
| `DELETE` | `/api/groups/:id`                               | Delete a group                                               |
| `GET`    | `/api/share-groups/:id`                         | Share group members and offsets (read-only)                  |
| `GET`    | `/api/streams-groups`                           | List streams groups (KIP-1071)                               |
| `GET`    | `/api/streams-groups/:id`                       | Streams group topology, members and tasks (read-only)        |
| `GET`    | `/api/events`                                   | **SSE** — instrumentation firehose behind the flow board     |
| `GET`    | `/api/streams`                                  | **SSE** — a [stream channel](#stream-channel)                |
| `POST`   | `/api/streams/:channelId/subscriptions`         | Start a live stream on a channel                             |
| `DELETE` | `/api/streams/:channelId/subscriptions/:id`     | Stop a live stream on a channel                              |
| `GET`    | `/api/acls`, `/api/quotas`, `/api/transactions` | Read-only cluster inspection                                 |

Message keys/values cross the wire as base64 (they're arbitrary bytes, not necessarily UTF-8); the
web UI decodes them per the viewer's chosen decoder. Sending a message accepts plain strings for
`key`/`value` directly — `value: null` is Kafka's tombstone, an explicit delete marker rather than
"no value".

## Message tail

`GET /api/topics/:name/tail` streams records produced after it opens, on every partition or on
the one named by `partition`. Its events:

- `start` comes first, with `{ positions: [{ partition, offset }] }`: the offset where the stream
  starts reading on each partition.
- `message` carries one record.
- `gap` with `{ dropped }` counts records the server dropped because the client fell behind.
- `tail-error` with `{ message }` reports a failure; the stream ends right after it.

To continue after a dropped connection, pass `resume` with the next offset to read per partition
as `partition:offset` pairs, such as `?resume=0:9,1:20`. A listed partition starts at that offset,
or at its earliest remaining record if retention has deleted older ones. A partition not listed
starts at its high watermark. When `start` names an offset past the one requested, the records in
between are gone; the UI reports them as missing instead of skipping them silently.

## Stream channel

Browsers open at most about six HTTP/1.1 connections per origin, shared by every tab. One
connection per live stream would leave none for ordinary requests, so the UI carries all of its
live streams over a single stream channel. A shared worker holds that channel for every Studio tab
of the origin. Browsers without shared workers open one channel per tab.

- `GET /api/streams` opens a channel. Its first event is `ready` with `{ channelId }`.
- `POST /api/streams/:channelId/subscriptions` with `{ id, path }` starts the stream route at
  `path`, such as `/api/topics/orders/tail?partition=0`. The client picks `id`, unique within the
  channel. The response is `201 { id }`. A request the stream route itself would reject gets the
  same status and error. Other errors are `404 unknown_channel`, `404 not_found` (no stream at
  `path`), `409 duplicate_subscription` and `429 subscription_limit` (64 per channel).
- The channel sends each event of the stream as `frame` with `{ id, event, data }`, where `event`
  and `data` are what the stream route sends. Frames can arrive before the `201`. When the server
  closes the stream, the channel sends `end` with `{ id }`.
- `DELETE /api/streams/:channelId/subscriptions/:id` stops a stream and always returns `200`.

A channel's subscriptions stop when its connection closes; a reconnect gets a new `channelId` and
subscribes again. Subscribing only reads, so these routes stay available in read-only mode. The
stream routes keep working on their own as plain SSE.

## Terminal sessions

The terminal uses the same token and origin/host checks as the rest of the API. It is an
interactive Kafka shell backed by `kafka-cli`, not a host shell.

- `POST /api/terminal/sessions` creates a session and returns `{ id, profile, readOnly }`.
- `GET /api/terminal/sessions/:id/events` is SSE. `output` events carry `{ data }` with terminal
  text/ANSI sequences; `exit` ends the session. A reconnect resets the terminal and replays the
  bounded recent output, avoiding duplicate display.
- `POST /api/terminal/sessions/:id/input` accepts `{ data }` (up to 8192 characters per request).
  Input is ordered and interpreted by the line editor. A command line is limited to 32768 characters.
- `POST /api/terminal/sessions/:id/resize` accepts `{ columns }` between 20 and 500.
- `DELETE /api/terminal/sessions/:id` ends the session and interrupts active work.

There are at most eight sessions per process. A session with no attached stream expires after
five minutes, and reconnect replay retains at most 512 KiB of recent output. Minimized terminals
keep their stream and session. Unknown/expired sessions return `404`; input from a session tied
to a previously active profile returns `409`. Profile changes start a fresh browser terminal.

Session-control POST/DELETE routes remain available in read-only mode. The embedded CLI guards
actual Admin calls on the server, including `admin call`; the Studio `produce` helper separately
checks read-only mode. A rejected command writes a CLI error and nonzero exit status to terminal
output. CLI confirmations and force requirements still apply in writable sessions. Shell
execution, file arguments and connection overrides are unavailable.

## Security

A local server that can speak to a possibly-production Kafka cluster is a real attack surface, so
none of this is optional:

- **Localhost by default.** The server binds `127.0.0.1` unless told otherwise with `--host`, which
  prints a loud warning when used.
- **A session token per process.** Delivered once, in the URL's hash (`#token=…`, never a query
  string or header the server itself would log), and required on every `/api/*` request afterward
  as `x-kafka-studio-token` (or, for the SSE routes, a `token` query parameter).
- **An Origin/Host allowlist**, rejecting a request naming a `Host` (or `Origin`) other than the
  address the server was told to bind — the standard defense against DNS rebinding against a local
  dev server.
- **Browser protections.** Open Studio in its own tab. Every response disallows framing,
  MIME sniffing and sending a referrer. The packaged app's Content Security Policy allows
  same-origin scripts and connections, including event streams. Only two inline scripts can
  run, identified by their SHA-256 hashes. Inline styles remain available for the splash,
  overlays and terminal. Trusted Types violations appear in the browser without blocking the app.
- **`--read-only`, enforced server-side.** Mutating REST operations are rejected with `403`.
  Terminal session controls remain available, but command execution checks actual Admin calls
  and message production on the server. Neither path relies on hiding UI controls.

Next: [Running it against a broker](../../guides/local-development/).

## Debugger operations

All routes use the session token and Origin/Host allowlist described above. POST streams use
fetch-based SSE with the token header, rather than EventSource, and cancel on response closure.
Each operation captures the active profile once. Four streamed operations can run concurrently.

- `POST /api/debug/scan` accepts `topics`, optional `predicates` (`field`, `operator`, `value`),
  `startTime`/`endTime` in milliseconds, `maxRecords` (1–10,000; default 1,000), and `maxResults`
  (1–1,000; default 200). Emits `progress`, then `result` containing base64 `records`, `scanned`,
  `matched`, `coverage`, `complete`, and a stop `reason`. Each coverage entry includes topic,
  partition, start, captured end, next offset, and completion. Scan results also carry
  `headerValues` to preserve repeated/null headers; ordinary `headers` remain last-value views.
- `POST /api/debug/replay` accepts `topic`, up to 100 `records` with base64/null key/value/header
  bytes, and `ratePerSecond` (1–100; default 10). Emits a `record` result for each attempted send,
  then `done`. Each result identifies its index and `sent`/`failed` status. Writes require
  writable mode. Delivery failures can be uncertain; stopping does not roll back writes.
- `POST /api/debug/scenario` accepts a version-1 scenario and emits `step` results then a final
  `result` with the run ID. Writes require writable mode. See the [debugger guide](../../guides/debugger/#repeatable-scenarios).
- `POST /api/debug/partition` accepts `topic`, UTF-8 `key`, and `partitioner` (`default` or
  `legacy`); returns `partition` and `partitionCount`.
- `POST /api/debug/compare` accepts `topic`, `left`, and `right` (configured profile names or
  `null` for the unnamed connection). Returns non-sensitive config `differences` and schema
  snapshots/status for each environment without changing the active profile. Available schema
  snapshots include `references`, `referencedSchemas`, and `referencesComplete`; unresolved or
  over-limit reference graphs are reported as unavailable.
- `GET /api/debug/schemas` lists subjects. Add `subject` to list versions, and `version`
  (number or `latest`) to fetch a schema.
- `POST /api/debug/schemas/decode` accepts base64 `value` and returns its decoded `value`.
- `POST /api/debug/schemas/encode` accepts schema `id`, JSON `value`, and optional Protobuf
  `messageType`; returns validated Confluent-framed base64 `value`. It does not produce events.

Scan, partition lookup, comparison, schema lookup, encoding, and decoding remain available in
read-only mode. Streaming failures use `operation-error` with a message. A disconnected stream
without a terminal `result`/`done` must not be treated as successful. Bounds, configuration,
and byte-preservation details are documented in the [debugger guide](../../guides/debugger/).
