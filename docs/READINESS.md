# `atc-queue` readiness contract

## Purpose
Durable message queue for service-to-service work: named queues, delays, priorities, dedupe keys,
leased pulls (ack/nack/extend), retries with exponential backoff, dead letters with redrive.
Delivery is at least once.

## Dependencies
`atc-audit` (optional, management events, buffered off the request path) and `atc-webhook-out`
(optional, `ops.queue.dead_letter` and `ops.queue.dead_expired` events through a publish-role key, best effort from a bounded in-memory queue).
Push subscriptions call the receiver URLs operators configure: https on public addresses unless
`PUSH_ALLOW_HTTP`/`PUSH_ALLOW_PRIVATE` are set, private targets only together with
`PUSH_ALLOWED_HOSTS` (checked again after DNS resolution), link-local and cloud metadata
addresses refused regardless. Nothing else.

## Persistence
SQLite at `DB_PATH` (`./data/queue.db`; Docker `/data/queue.db`), WAL. Tables: `queues`, `messages`
(indexes for due order, lease expiry and the per-queue unique `dedupe_key`), `counters` (lifetime
events per queue), `message_counts` (messages per queue and state, so depth limits and maintenance do not count the queue). Acked messages are deleted; dead letters expire after `DEAD_RETENTION_DAYS`.
4 migrations by `user_version` (v1 base schema, v2 push delivery columns on `queues`, v3 TTL/dead-letter-queue/depth/push-policy columns on `queues` and `expires_at`/`meta` on `messages` with the partial `messages_expires` index, v4 `message_counts`, kept by triggers, and the partial indexes `messages_due` and `messages_dead`), snapshot before upgrading, no down migrations.

## Health / readiness
`/health` no I/O. `/ready` database ping cached 10 s; a failure answers `503 { status: 'unavailable', error: 'a dependency is not ready' }` and logs the cause (never returned: the route needs no credentials).

## Graceful shutdown
`SIGTERM`: reaper stops, open long-polls end at once (answer with no messages), HTTP drains, the push
delivery in flight settles, the event publisher closes, `audit.drain({ timeoutMs: AUDIT_DRAIN_MS })`
keeps delivering the buffered audit events with backoff until the buffer is empty or the budget is
spent, `audit.close()` makes one last request per pending batch (what still fails is lost and logged
once), the database closes, exit 0. The force-exit budget is derived, not fixed: `Config.forceExitMs`
= `PUSH_MAX_TIMEOUT_MS` (the ceiling of a queue's own `push.timeoutMs`, default `PUSH_TIMEOUT_MS`; 0 when push is off) + `AUDIT_DRAIN_MS` + 5 000 margin = 20 000 ms by default. PM2's
`kill_timeout` is 205 000 ms: it cannot read `.env`, so it covers the largest values validation allows
(120 000 + 60 000 + 5 000 + 20 000 headroom); `test/shutdown.test.js` checks both. An unhandled
rejection runs the same steps and exits 1. Leased messages stay leased and are reclaimed after their
leases expire on the next start.

## Resource limits
`MAX_MESSAGE_BYTES` 256 KiB, `MAX_QUEUE_DEPTH` 100 000, `MAX_BATCH` 100, `MAX_WAIT_SEC` 20,
`MAX_QUEUES` 500, `BODY_LIMIT` `MAX_BATCH` x message size + 64 KiB (≥ 1 MiB), `RATE_LIMIT_MAX` 6 000/min per key.

## Timeouts
Long-poll ≤ `MAX_WAIT_SEC`; an idle poll peeks with a read-only query every 200 ms (no write lock) and an enqueue in the same process wakes it at once; ends when the client disconnects, without leasing anything for it.

## Retry policy
For consumers: nack or lease expiry → backoff `base * 2^(attempts-1)` ≤ max; dead after
`maxAttempts`. A redrive resets the attempts and drops the TTL. The service itself makes no outbound calls besides audit.

## Idempotency
Enqueue with a `dedupeKey` is idempotent while the message exists. Enqueue, batch enqueue, purge
and redrive also honour `Idempotency-Key` (core `Idempotency`, 24 h, per API key and caller): a
repeat replays the first 2xx answer. Ack is fenced on the lease
token (a second ack answers 404, a stale token 409). Pull is not idempotent.

## Backup / restore
The SQLite file. After a restore, messages leased at backup time are redelivered once their leases
expire (at-least-once holds).

## Metrics
`queue_messages{queue,state}`, `queue_oldest_ready_seconds{queue}`, `queue_events_total{queue,event}`
(database), `queue_process_uptime_seconds`. Scoped keys see only their queues.

## Logging / tracing

Request lines name the route (`req.url` is its pattern, with generated ids filled in), never the URL: no query string,
address, search term or token. Error texts lose credentials, path and query of URLs, e-mail addresses and quoted JSON
input (service-core `LogFields`).

Fastify request logs with request id and trace context, `authorization` redacted; message bodies
never logged.

## Security model
Bearer keys with `read`/`write`/`readwrite`/`admin` and optional queue scopes enforced on every
route, list, stats and metrics. Lease tokens are random UUIDs returned only to the puller.

## Scaling model
**B — single-node stateful.** One process per SQLite file (`instances: 1`). Claims run in
`BEGIN IMMEDIATE` transactions, so a message is never leased twice even under concurrent pulls.

## Known failure modes
- Consumer crash after work, before ack: redelivered after the lease (at least once).
- Disk full: enqueue fails with 500, nothing partial is stored.
- A very long `visibilitySec` hides a message for that long after a consumer crash.
