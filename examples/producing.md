# Producing

```bash
qcurl -X POST $QUEUE/v1/queues/emails/messages -d '{ "body": { "to": "ayse@example.com", "template": "welcome" }, "priority": 5, "dedupeKey": "welcome:u_42" }'
# 201 { "message": { "id": "msg_mv8...", "state": "ready", "attempts": 0, ... }, "deduplicated": false }
```

- `body`: any JSON, at most `MAX_MESSAGE_BYTES` (256 KiB) encoded.
- `priority`: −100…100, higher first; ties go to the oldest due message.
- `delaySec`: invisible until then (`state: "delayed"`), up to 14 days.
- `dedupeKey`: while a message with that key is in the queue (ready, delayed, leased or dead), enqueuing it again answers `200` with that message and `deduplicated: true`. After it is acked or deleted the key is free again. Use it to make producers safe to retry.
- `ttlSec`: the message expires after this many seconds if not consumed (`expiresAt`); 0 = never; omitted = the queue's `defaultTtlSec`. Must exceed `delaySec`. See [Message TTL](ttl.md).

A queue that is full answers `429 QUEUE_FULL` with `details: { depth, limit }`, whether the limit is the queue's own `maxDepth` or the server's `MAX_QUEUE_DEPTH`: back off and retry later. A repeat of a `dedupeKey` the queue still holds adds nothing and is answered with `200` on a full queue too.

## Batch

```bash
qcurl -X POST $QUEUE/v1/queues/emails/messages/batch -d '{ "messages": [ { "body": 1 }, { "body": 2, "delaySec": 600 } ] }'
```

One transaction; up to `MAX_BATCH` (100). A batch that would exceed the queue's `maxDepth` or `MAX_QUEUE_DEPTH` is refused as a whole (`429 QUEUE_FULL`).
