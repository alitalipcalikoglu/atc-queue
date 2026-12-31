# Message TTL

Since 1.38 a message can expire: a job that is pointless after a deadline (a "your table is ready"
notification, a cache warm-up, a presence ping) should not be delivered an hour late. A message past
its TTL is removed by the maintenance sweep (every `REAP_MS`, 1 s) instead of being pulled.

## Per message or per queue

```bash
qcurl -X POST $QUEUE/v1/queues/notifications/messages -d '{ "body": { "to": "u_42", "text": "Your table is ready" }, "ttlSec": 600 }'
# 201 { "message": { "id": "msg_...", "expiresAt": "2026-09-17T10:10:00.000Z", ... } }

qadmin -X PUT $QUEUE/v1/queues/notifications -d '{ "defaultTtlSec": 900 }'   # messages without ttlSec expire after 15 min
qcurl -X POST $QUEUE/v1/queues/notifications/messages -d '{ "body": "keep", "ttlSec": 0 }'   # 0 = never, even with a default
```

`ttlSec` must be greater than `delaySec`, otherwise the message would expire before it is due
(`400 INVALID_ARGUMENT`). TTLs go up to one year.

## What happens at expiry

- From `expiresAt` on, a message is no longer pulled or pushed, also in the moment before the sweep.
- A `ready` or `delayed` message past `expiresAt` is deleted by the sweep, counted in the queue's
  `ttl_expired` counter and in `/metrics` as `queue_expired_total{queue}`.
- When the queue has a [dead-letter queue](dead-letter-queues.md), the message is moved there instead,
  with `meta.origin.reason = "expired"`, so expired work can still be inspected or redriven.
  While the dead-letter queue is full, it stays `dead` in its own queue.
- A `leased` message is never taken from its consumer. If it is nacked (or its lease runs out) after
  the TTL passed, it goes back to `ready` and the next sweep removes it; an ack still deletes it.
- A `dead` message in place follows `DEAD_RETENTION_DAYS`, not the TTL. A redrive drops the TTL
  (`expiresAt: null`): sending the message back to work is a decision that it is still wanted, even
  after its deadline.

```bash
qcurl $QUEUE/v1/queues/notifications      # counters: { "enqueued": 120, "ttl_expired": 7, ... }
curl -H "Authorization: Bearer $KEY" $QUEUE/metrics | grep queue_expired_total
# queue_expired_total{queue="notifications"} 7
```

## Pitfalls

- The sweep removes at most 1000 expired messages per run; a huge backlog drains over a few seconds.
- Dedupe keys are freed when the message expires, like after an ack: a producer that retries after
  the expiry enqueues a fresh message.
- TTL is about delivery deadlines, not retention: acked messages are deleted at once anyway.
