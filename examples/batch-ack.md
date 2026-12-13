# Batch ack and nack

A consumer that pulls ten messages should not need ten round trips to settle them. Since 1.38 the
lease operations take batches of receipts: `POST /v1/queues/:name/messages/ack` and
`POST /v1/queues/:name/messages/nack`, up to 100 `{ id, leaseToken }` pairs per call.

```bash
qcurl -X POST $QUEUE/v1/queues/emails/messages/ack -d '{
  "receipts": [
    { "id": "msg_a...", "leaseToken": "9f1c...-..." },
    { "id": "msg_b...", "leaseToken": "71d0...-..." }
  ]
}'
```

```json
{ "results": [ { "id": "msg_a...", "ok": true }, { "id": "msg_b...", "ok": false, "code": "LEASE_LOST" } ] }
```

Each receipt succeeds or fails on its own; the call is `200` as long as the request was valid. A
failed receipt carries `code`: `LEASE_LOST` (the token is not current: expired, already acked, or
held by another consumer) or `MESSAGE_NOT_FOUND` (acked, deleted or purged). Nothing is rolled back.

Nack takes the same `delaySec`, `error` and `dead` as the single call and applies them to every
receipt; each result also says what happened:

```bash
qcurl -X POST $QUEUE/v1/queues/emails/messages/nack -d '{ "receipts": [ { "id": "msg_c...", "leaseToken": "..." } ], "error": "smtp 451 try later" }'
# { "results": [ { "id": "msg_c...", "ok": true, "outcome": "retry" } ] }
```

More than 100 receipts is `413 BATCH_TOO_LARGE`, the platform's one code for an oversize batch.

## In a worker loop

```js
const { messages } = await (await post('/pull', { max: 50, waitSec: 20 })).json();
const done = [];
const failed = [];
await Promise.all(messages.map(async (m) => {
  try { await handle(m.body); done.push({ id: m.id, leaseToken: m.leaseToken }); }
  catch { failed.push({ id: m.id, leaseToken: m.leaseToken }); }
}));
if (done.length) await post('/messages/ack', { receipts: done });
if (failed.length) await post('/messages/nack', { receipts: failed, error: 'handler failed' });
```

## Pitfalls

- Settle before `leaseUntil`: a batch acked after the lease ran out answers `LEASE_LOST` per receipt and
  the messages are already visible to other consumers.
- The counters (`acked`, `nacked`) and the console's "pulled/acked" numbers count successful receipts only.
- Like the single calls, batch ack and nack are not replayed by `Idempotency-Key`; repeating a batch
  simply yields `LEASE_LOST`/`MESSAGE_NOT_FOUND` for what was already settled.
