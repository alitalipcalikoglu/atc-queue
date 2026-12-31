# Dead-letter queues

Without one, a message that dies stays in its queue as `state: "dead"` (see
[Retries and dead letters](dead-letters.md)). Since 1.38 a queue can name another queue as its
`deadLetterQueue`: dead messages move there as ordinary ready messages, so a separate consumer, an
alert or an operator can deal with them while the origin queue stays clean.

## Set it up

```bash
qadmin -X PUT $QUEUE/v1/queues/emails-dlq -d '{ "description": "Dead e-mail jobs", "maxDepth": 10000 }'
qadmin -X PUT $QUEUE/v1/queues/emails -d '{ "deadLetterQueue": "emails-dlq" }'
```

The dead-letter queue must exist, must not be the queue itself and must not dead-letter back into it
(`400 INVALID_ARGUMENT`), and a queue-scoped admin key may only name a queue inside its scope
(`403 FORBIDDEN`). `"deadLetterQueue": null` detaches it; from then on dead messages stay in
place again.

## What moves, and how

A message moves when it dies for any reason: attempts used up (`reason: "attempts"`), a consumer's
`dead: true` (`"nack"`), a lease that ran out on the last attempt (`"lease"`), or its TTL passed
(`"expired"`, see [Message TTL](ttl.md)). It keeps its id and body; `attempts` is reset to 0, the
dedupe key and TTL are dropped (they belonged to the origin queue), and `meta.origin` records where
it came from. A `nack` with `dead: true` that moves the message answers `outcome: "dead"` with the
message as it now sits in the dead-letter queue (`message.queue` is the dead-letter queue):

```bash
qcurl "$QUEUE/v1/queues/emails-dlq/messages?limit=50"
```

```json
{ "items": [ {
  "id": "msg_a...", "queue": "emails-dlq", "state": "ready", "attempts": 0, "body": { "to": "ayse@example.com" },
  "lastError": "smtp 451 try later",
  "meta": { "origin": { "queue": "emails", "attempts": 5, "lastError": "smtp 451 try later", "reason": "attempts", "at": "2026-09-17T10:05:00.000Z" } }
} ], "nextCursor": null }
```

The origin queue's `dead` counter still counts it; the dead-letter queue's `dead_lettered` counter
counts arrivals. `ops.queue.dead_letter` events include moved messages. The origin queue's depth no
longer shows them: `GET /v1/queues/emails` reports `depth.dead: 0`.

A dead-letter queue is a queue: pull from it, push it, pause it, give it a TTL or its own
dead-letter queue (any chain, but never a ring: `400 INVALID_ARGUMENT` names it), browse it in the console.

## Redrive back

After the cause is fixed, send messages home:

```bash
qadmin -X POST $QUEUE/v1/queues/emails-dlq/redrive -d '{ "all": true, "back": true }'          # { "redriven": 37 }
qadmin -X POST $QUEUE/v1/queues/emails-dlq/redrive -d '{ "ids": ["msg_a..."], "back": true }'
```

Each message returns to its own origin queue (a dead-letter queue may collect from several), ready at
once with `attempts: 0`, `lastError: null` and `meta: { "redrivenFrom": "emails-dlq" }`. Messages
currently leased by a dead-letter consumer are not touched; messages whose origin queue was deleted,
or is full, or lies outside the calling key's queue scope, stay and are counted in `skipped`
(`{ "redriven": 36, "skipped": 1 }`). Without `back`, redrive keeps its old meaning (in-table dead
letters of this queue back to ready).

## Edge cases

- Dead-letter queue full (`maxDepth` or `MAX_QUEUE_DEPTH`) or deleted meanwhile: the message stays
  `dead` in the origin queue, as before 1.38. An expired message too (`lastError: "expired"`); its
  dedupe key is free again.
- `DELETE /v1/queues/emails-dlq` is `409 QUEUE_NOT_EMPTY` with `details.users: ["emails"]` while queues
  point at it; `force=true` deletes it and detaches them.
- A message in the dead-letter queue that dies again (its consumer nacks it to death) follows the
  dead-letter queue's own settings: in place, or on to its dead-letter queue.
