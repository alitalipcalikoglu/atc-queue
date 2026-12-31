# atc-queue

Durable message queue for service-to-service work, on SQLite. Named queues; enqueue with delay, priority and a dedupe key; pull with a visibility lease and long-poll; ack, nack and extend fenced on a lease token; retries with exponential backoff; dead letters with browse and redrive; purge; per-queue stats and metrics. Delivery is at least once. HTTP only.

Runtime dependencies: `fastify`, `@fastify/rate-limit`, `@atc-web/atc-service-core`. Storage is SQLite via `node:sqlite` (Node 22.13+).

## Run

```bash
cp .env.example .env        # set QUEUE_API_KEYS
npm ci
npm run dev
```

Production: `npm ci --omit=dev && pm2 start ecosystem.config.cjs`, or `docker build -t atc-queue . && docker run -p 3016:3016 -v atc-queue-data:/data --env-file .env atc-queue`.

Tests and type check: `npm test`, `npm run typecheck`.

## Model

- **Queue**: name, `visibilitySec` (default lease), `maxAttempts`, `backoffBaseSec`/`backoffMaxSec`, `paused`; since 1.38 `defaultTtlSec` (0 = never), `deadLetterQueue` (another queue, or null), `maxDepth` (0 = only `MAX_QUEUE_DEPTH`).
- **Message**: JSON body, `priority`, optional `delaySec`, `dedupeKey` and `ttlSec` (`expiresAt`; the queue's `defaultTtlSec` when omitted). States: `ready` (due), `delayed` (ready, not yet due), `leased`, `dead`.
- **TTL**: the maintenance sweep removes a ready message past `expiresAt` (counter `ttl_expired`, metric `queue_expired_total`), or moves it to the dead-letter queue with reason `expired`. Between its expiry and the sweep it is not delivered any more, and its dedupe key is free. A leased message is left to its consumer and expires on the next sweep after it comes back.
- **Depth**: enqueue beyond the queue's `maxDepth` or the server's `MAX_QUEUE_DEPTH` is `429 QUEUE_FULL` with `details.depth`/`details.limit`; `queue_depth{queue}` is the gauge.
- **Batch ack/nack**: `POST /v1/queues/:name/messages/ack` and `…/nack` take up to 100 `{ id, leaseToken }` receipts and answer one result per receipt (`ok`, or `code: LEASE_LOST | MESSAGE_NOT_FOUND`; nack adds `outcome`); more is `413 BATCH_TOO_LARGE`.
- **Pull** leases due messages (priority, then oldest) for `visibilitySec`; every delivery is an attempt. **Ack** deletes; **nack** makes it visible after `delaySec` or the backoff, or dead when attempts are used up (or `dead: true`); **extend** moves the lease end. An expired lease counts as a failed delivery.
- **Dead letters** stay until redriven (attempts reset, TTL dropped), deleted, purged or `DEAD_RETENTION_DAYS`. With a `deadLetterQueue`, a dying message (attempts used up, `dead: true`, a lease that ran out on the last attempt, or TTL expiry) is instead moved there as a ready message with the same id: attempts reset, dedupe key and TTL dropped, `meta.origin = { queue, attempts, lastError, reason, at }`. Consume the dead-letter queue like any other, or `POST /v1/queues/:dlq/redrive { ids | all, back: true }` to send messages back to their origin (`meta.redrivenFrom`). A full or deleted dead-letter queue leaves the message `dead` in place. Deleting a dead-letter queue is refused while queues use it unless `force=true`, which detaches them.
- **Push** (optional, `PUSH_SECRETS_KEY` set): a queue with `push: { url, secret, concurrency, retry?, timeoutMs? }` is delivered by the service itself. `retry: { maxAttempts, backoffBaseSec, backoffCapSec }` is the push path's own policy, separate from the queue's `maxAttempts`/backoff that rule pulls (omit to keep, `null` to clear); `timeoutMs` overrides `PUSH_TIMEOUT_MS` for this queue up to `PUSH_MAX_TIMEOUT_MS`. `/metrics` has the histograms `queue_push_duration_seconds{queue}` and `queue_push_lag_seconds{queue}` (due to start). Due messages are leased and POSTed to `url` as `{ id, queue, attempt, priority, enqueuedAt, body }`, signed in `x-queue-signature` (`t=<unix>,v2=<hex HMAC-SHA256(secret, "<t>.POST\n<path?query>\n<body>")>`, the webhook-out format, bound to the receiver's path). 2xx acks; any other answer or a timeout nacks, so backoff, `maxAttempts` and dead letters work as for pulls. Pulls on a push queue answer `409 INVALID_STATE`; `push: null` switches back. The secret is stored encrypted and never returned; the URL is SSRF-checked on every delivery after DNS resolution (https and public addresses by default; `PUSH_ALLOW_PRIVATE` only together with a `PUSH_ALLOWED_HOSTS` list, and a private address only for a listed host; link-local 169.254.0.0/16, fe80::/10 and cloud metadata addresses are always refused) and its address pinned per delivery.
- **Dedupe**: while a message with the key is in the queue, enqueuing the key again returns that message (`deduplicated: true`).

## API

| Method | Path | Role | Purpose |
|---|---|---|---|
| GET | `/health`, `/ready`, `/v1/info` | none | Probes, identity |
| GET | `/metrics` | read | Prometheus text (only the key's queues) |
| GET | `/v1/queues` | read | Queues with depth |
| PUT / GET / DELETE | `/v1/queues/:name` | admin / read / admin | Create or update settings; depth, oldest due, counters; delete (`force=true` with messages) |
| POST | `/v1/queues/:name/purge` | admin | `{ state: ready\|dead\|all }` |
| POST | `/v1/queues/:name/redrive` | admin | `{ ids }` or `{ all: true }` → `{ redriven, skipped }`; `back: true` sends dead-lettered messages back to their origin queues (skipped: origin gone, full or outside the key's scope) |
| POST | `/v1/queues/:name/messages` | write | Enqueue one (`201`, or `200` deduplicated; `429 QUEUE_FULL` at `maxDepth`/`MAX_QUEUE_DEPTH`) |
| POST | `/v1/queues/:name/messages/batch` | write | Enqueue up to `MAX_BATCH` in one transaction; more is `413 BATCH_TOO_LARGE` |
| GET | `/v1/queues/:name/messages` | read | Browse by `state`, cursor paging |
| POST | `/v1/queues/:name/pull` | write | `{ max, visibilitySec, waitSec }` → leased messages with `leaseToken` |
| POST | `/v1/queues/:name/messages/:id/ack` / `nack` / `extend` | write | Lease operations (`leaseToken`) |
| POST | `/v1/queues/:name/messages/ack` / `nack` | write | Up to 100 receipts `{ id, leaseToken }` → `{ results: [{ id, ok, code?, outcome? }] }`; more is `413 BATCH_TOO_LARGE` |
| GET / DELETE | `/v1/queues/:name/messages/:id` | read / admin | One message; delete one that is not leased |
| GET | `/v1/stats` | read | Totals and per queue |

Errors: `{ "error": { "code", "message" } }` — `VALIDATION_FAILED`, `INVALID_ARGUMENT`, `PUSH_DISABLED`, `INVALID_PUSH_URL` (400), `UNAUTHORIZED` (401), `FORBIDDEN` (403), `QUEUE_NOT_FOUND`, `MESSAGE_NOT_FOUND`, `NOT_FOUND` (404), `LEASE_LOST`, `QUEUE_NOT_EMPTY`, `INVALID_STATE`, `LIMIT_EXCEEDED` (409), `MESSAGE_TOO_LARGE`, `BATCH_TOO_LARGE` (413), `QUEUE_FULL`, `RATE_LIMITED` (429). Full contract: [openapi.yaml](openapi.yaml).

## Conventions

- Lists answer `{ items, nextCursor }`; pass `nextCursor` back as `cursor`. Queues are a complete list (`nextCursor: null`); messages page in queue order with an opaque cursor (one the list did not issue is `400 INVALID_CURSOR`). Messages have `msg_<time><random>` ids (the platform's one id format); queue names are natural keys.
- Enqueue, batch enqueue, purge and redrive honour `Idempotency-Key`: a repeat with the same key (per API key and caller — the console's `X-Actor` counts — for 24 h) replays the first 2xx answer with `Idempotent-Replayed: true`; another body is `409 IDEMPOTENCY_MISMATCH`. `dedupeKey` still deduplicates while the message exists. Pull, ack, nack and extend are never replayed.

## Examples

Producing, consuming with a worker loop, retries and dead letters, scoped keys: [examples/README.md](examples/README.md).

## Configuration

| Variable | Default | Meaning |
|---|---|---|
| `PORT`, `HOST` | `3016`, `0.0.0.0` | Listen address |
| `QUEUE_API_KEYS` | required | `id:secret[:role[:queue+queue]]`; role `read`, `write`, `readwrite` (default), `admin` |
| `MAX_MESSAGE_BYTES` | `262144` | Encoded body size |
| `MAX_QUEUE_DEPTH` | `100000` | Messages per queue (`429 QUEUE_FULL`); a queue's own `maxDepth` may be lower |
| `MAX_BATCH`, `MAX_WAIT_SEC` | `100`, `20` | Messages per batch/pull; longest long-poll |
| `MAX_QUEUES` | `500` | |
| `DEAD_RETENTION_DAYS`, `REAP_MS` | `14`, `1000` | Dead-letter expiry; lease reaper interval |
| `DB_PATH`, `DB_BACKUP_DIR`, `BODY_LIMIT`, `RATE_LIMIT_MAX` | `./data/queue.db`, –, `MAX_BATCH` x message + 64 KiB (≥ 1 MiB), `6000` | A full batch of the largest messages fits, so an oversized message is `413 MESSAGE_TOO_LARGE`, not a bare 413 |
| `TRUSTED_PROXIES` | empty | Reverse proxies whose `X-Forwarded-*` headers count: addresses and CIDR ranges, comma separated, no host names. Behind atc-gateway the address it connects from (`127.0.0.1,::1` on one host, the container's fixed address in a Compose network); never a range clients connect from. The headers of any other peer are ignored. An unusable entry, or a leftover `TRUST_PROXY` or `TRUST_PROXY_HOPS`, stops the start |
| `TLS_CERT_PATH`, `TLS_KEY_PATH`, `LOG_LEVEL` | | As in every service |
| `PUSH_SECRETS_KEY` | empty | 64 hex chars; turns push delivery on and encrypts the per-queue signing secrets |
| `PUSH_ALLOW_HTTP`, `PUSH_ALLOW_PRIVATE`, `PUSH_ALLOWED_HOSTS` | `false`, `false`, empty | Push targets: allow plain http; allow private/loopback addresses (startup fails unless `PUSH_ALLOWED_HOSTS` is set); restrict to these hosts (and subdomains). Link-local and metadata addresses are always refused |
| `PUSH_TIMEOUT_MS`, `PUSH_INTERVAL_MS` | `10000`, `500` | Per delivery, address lookup included, unless the queue sets `push.timeoutMs`; how often push queues are scanned (an enqueue also starts delivery at once) |
| `PUSH_MAX_TIMEOUT_MS` | `PUSH_TIMEOUT_MS` | Largest `push.timeoutMs` a queue may set (never below `PUSH_TIMEOUT_MS`, at most 120 000); the shutdown budget is sized from it |
| `WEBHOOK_OUT_URL`, `WEBHOOK_OUT_API_KEY`, `WEBHOOK_OUT_TIMEOUT_MS` | empty, empty, `5000` | Publish events to atc-webhook-out (URL and key both or neither; a `publish` key) |
| `AUDIT_URL`, `AUDIT_API_KEY` | empty | Forward audit events (both or neither) |
| `AUDIT_DRAIN_MS` | `5000` | Shutdown budget for delivering the audit backlog (`30s` and the other duration forms are accepted, at most `60000`). The force-exit budget is `PUSH_MAX_TIMEOUT_MS` + `AUDIT_DRAIN_MS` + 5 000 (20 000 ms by default, since `PUSH_MAX_TIMEOUT_MS` defaults to `PUSH_TIMEOUT_MS`); PM2 `kill_timeout` (205 000) covers the largest values validation allows, see [docs/READINESS.md](docs/READINESS.md) |

## Breaking changes

- **1.38: `QUEUE_FULL` is `429`** (was `409`): a full queue, whether by the queue's `maxDepth` or the server's `MAX_QUEUE_DEPTH`, is a back-off signal like a rate limit, and now carries `details.depth`/`details.limit`. Producers that matched on the status must accept both.
- **1.38: dead messages of a queue with a `deadLetterQueue` leave the queue.** They no longer appear as state `dead` in the origin queue's browse, depth or `redrive`; they are ready messages in the dead-letter queue with `meta.origin`. Queues without a `deadLetterQueue` behave as before.
- **1.34: push signatures bind method and path.** `x-queue-signature` tags are now `v2 = HMAC-SHA256(secret, "<t>.POST\n<path?query>\n<body>")` instead of `v1` over the body alone, so a signature captured on one receiver path cannot be replayed against another within the 300 s window. Receivers must include `POST` and the request path with its query string when verifying, see [examples/push.md](examples/push.md); a receiver still checking `v1` rejects every delivery until it is updated. Queue secrets are unchanged.
- **1.34: a batch over `MAX_BATCH` is `413 BATCH_TOO_LARGE`** (was `400 VALIDATION_FAILED`), the platform's one code for an oversize batch.

## Security notes

- Every route checks the key's role (`read` | `write` | `readwrite` | `admin`, the platform scheme) before body validation, so a key without the role gets `403 FORBIDDEN` first, and its queue scope; scoped keys see only their queues in lists, stats and metrics. The scope also binds what a queue may route into: a scoped admin may set a `deadLetterQueue` only inside its scope (`403 FORBIDDEN`), and `redrive { back: true }` skips messages whose origin queue is outside the key's scope (`skipped` in the response), so a scoped key cannot move messages into queues it may not touch.
- Lease tokens are random and returned only to the puller; ack/nack/extend are fenced on them.
- Message bodies are opaque JSON, never logged or audited.

## Code layout

```
src/
  application.js        composition root, lease reaper, lifecycle
  config.js, db.js, types.js
  domain/queue-service.js  queue rules: enqueue (TTL, depth), pull/long-poll, ack/nack/extend (single and batch), dead letters and dead-letter queues, redrive (back), TTL sweep, purge, stats
  domain/pusher.js         push delivery loop, per-queue retry policy and timeout, duration and lag histograms
  metrics/histogram.js     Prometheus histogram with one label
  store/queue-store.js     SQLite statements, transactional claims, lease fencing, counters, dead-letter moves
  http/                    QueueApi routes, ApiKeyAuth (roles, queue scopes), Schemas, Views
test/                      node:test suites
```

## Out of scope by design

- Exactly-once delivery, FIFO groups and strict per-key ordering (priority, then due time, then arrival is the order).
- Topics and fan-out (one message to several endpoints): use atc-webhook-out. Push delivery sends each message to one queue's URL.
- Message dedupe after a message is gone (keys are free once acked or deleted).
- Clustering or replication; one process owns one SQLite file.

## Events

With `WEBHOOK_OUT_URL` set the service publishes `ops.queue.dead_letter` (per queue, when its dead-letter count grew since the last maintenance run; messages moved to a dead-letter queue count too) and `ops.queue.dead_expired` (dead letters removed by retention). Best effort; see [examples/events.md](examples/events.md).

## Audit events

With `AUDIT_URL` and `AUDIT_API_KEY` set, management actions are forwarded (`success`, or `denied` on 403): `atc-queue.queue.upsert` (meta: created, settings), `atc-queue.queue.delete`, `atc-queue.queue.purge` (meta: state, removed), `atc-queue.message.redrive` (meta: redriven, `back` when sending dead-lettered messages home), `atc-queue.message.delete`. The data plane (enqueue, pull, ack, nack, extend) is not audited (high volume; visible in counters and metrics). Details: [examples/audit-events.md](examples/audit-events.md).

## Scaling model

**B — single-node stateful.** One process per SQLite file; claims are transactional, so concurrent pulls never lease a message twice. See [docs/READINESS.md](docs/READINESS.md).

## Observability

Request logs with request id and trace context; `/metrics` (depth by state, oldest due age, lifetime events); `/v1/stats`; `/ready`.

Event publishing is observable as `events_publish_enabled`, `events_publish_total{result="published|sent|dropped|failed"}` and `events_publish_pending`.

Audit forwarding is observable too: `audit_forward_enabled`, `audit_forward_events_total{result="recorded|sent|dropped|failed"}`, `audit_forward_pending` and `audit_forward_refused_status` (the HTTP status with which the audit service currently refuses this one, for example 401 for a wrong key; 0 = none). A rising `dropped`, a `pending` that does not drain or a non-zero `refused_status` means audit events are being lost or delayed; alert on it.

## Backup / restore

The SQLite file at `DB_PATH`. `sqlite3 data/queue.db "VACUUM INTO 'backup.db'"` takes an online copy. After a restore, messages that were leased at backup time are redelivered once their leases expire.

## License

MIT, see [LICENSE](LICENSE).
