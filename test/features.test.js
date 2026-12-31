import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { test } from 'node:test';
import { NetGuard } from '@atc-web/atc-service-core/http';
import { SecretBox } from '@atc-web/atc-service-core/secrets';
import { Config } from '../src/config.js';
import { Database } from '../src/db.js';
import { Pusher } from '../src/domain/pusher.js';
import { QueueService } from '../src/domain/queue-service.js';
import { QueueApi } from '../src/http/queue-api.js';
import { QueueStore } from '../src/store/queue-store.js';
import { ADMIN_KEY, READ_KEY, RW_KEY, SCOPED_ADMIN_KEY, bearer, buildApp, manualClock, testEnv } from './helpers.js';

const json = (/** @type {import('light-my-request').Response} */ r) => JSON.parse(r.body);
const H = { ...bearer(ADMIN_KEY) };
const W = { ...bearer(RW_KEY) };

test('migration 3: policy columns on queues and messages with safe defaults', () => {
  const db = new Database(':memory:');
  assert.equal(db.schemaVersion, Database.MIGRATIONS.length);
  const q = Object.fromEntries(/** @type {{ name: string, dflt_value: string|null, notnull: number }[]} */ (db.prepare('PRAGMA table_info(queues)').all()).map((c) => [c.name, c]));
  assert.deepEqual([q.default_ttl_sec.dflt_value, q.max_depth.dflt_value, q.dead_letter_queue.notnull, q.push_retry.notnull, q.push_timeout_ms.notnull], ['0', '0', 0, 0, 0]);
  const m = Object.fromEntries(/** @type {{ name: string, notnull: number }[]} */ (db.prepare('PRAGMA table_info(messages)').all()).map((c) => [c.name, c]));
  assert.deepEqual([m.expires_at.notnull, m.meta.notnull], [0, 0]);
  assert.ok(db.prepare("SELECT name FROM sqlite_master WHERE type = 'index' AND name = 'messages_expires'").get());
});

test('TTL: ttlSec per message or defaultTtlSec per queue; the sweep removes expired ready messages and counts them; a leased one waits for its consumer', async (t) => {
  const clock = manualClock();
  const { app, service, store } = await buildApp(undefined, {}, clock.now);
  t.after(() => app.close());
  await app.inject({ method: 'PUT', url: '/v1/queues/jobs', headers: H, payload: { defaultTtlSec: 60 } });
  assert.equal(json(await app.inject({ url: '/v1/queues/jobs', headers: H })).queue.defaultTtlSec, 60);
  const def = json(await app.inject({ method: 'POST', url: '/v1/queues/jobs/messages', headers: W, payload: { body: 'a' } })).message;
  const own = json(await app.inject({ method: 'POST', url: '/v1/queues/jobs/messages', headers: W, payload: { body: 'b', ttlSec: 10 } })).message;
  const forever = json(await app.inject({ method: 'POST', url: '/v1/queues/jobs/messages', headers: W, payload: { body: 'c', ttlSec: 0 } })).message;
  assert.deepEqual([def.expiresAt, own.expiresAt, forever.expiresAt], [new Date(clock.now() + 60_000).toISOString(), new Date(clock.now() + 10_000).toISOString(), null]);
  const bad = await app.inject({ method: 'POST', url: '/v1/queues/jobs/messages', headers: W, payload: { body: 'd', delaySec: 30, ttlSec: 30 } });
  assert.deepEqual([bad.statusCode, json(bad).error.code], [400, 'INVALID_ARGUMENT'], 'a TTL that ends before the delay is refused');
  // Lease the 10 s one, then let the clock pass both TTLs: the leased message is not touched.
  const [leased] = json(await app.inject({ method: 'POST', url: '/v1/queues/jobs/pull', headers: W, payload: { max: 1, visibilitySec: 300 } })).messages;
  assert.equal(leased.id, def.id, 'priority then arrival: the first message');
  clock.advance(61_000);
  assert.equal(service.maintain().ttlExpired, 1, 'only the ready one past its TTL');
  assert.equal(store.get('jobs', own.id), undefined);
  assert.equal(store.get('jobs', def.id)?.state, 'leased');
  assert.equal(store.get('jobs', forever.id)?.state, 'ready');
  // Nacked back to ready, the expired message goes on the next sweep.
  await app.inject({ method: 'POST', url: `/v1/queues/jobs/messages/${def.id}/nack`, headers: W, payload: { leaseToken: leased.leaseToken, delaySec: 0 } });
  assert.equal(service.maintain().ttlExpired, 1);
  assert.equal(store.counters('jobs').ttl_expired, 2);
  const metrics = await app.inject({ url: '/metrics', headers: bearer(READ_KEY) });
  assert.match(metrics.body, /queue_expired_total\{queue="jobs"\} 2/);
  assert.match(metrics.body, /queue_depth\{queue="jobs"\} 1/);
});

test('batch ack and nack: per-receipt results, counters, 413 over the receipt cap', async (t) => {
  const { app, store } = await buildApp();
  t.after(() => app.close());
  await app.inject({ method: 'PUT', url: '/v1/queues/jobs', headers: H, payload: { maxAttempts: 2 } });
  await app.inject({ method: 'POST', url: '/v1/queues/jobs/messages/batch', headers: W, payload: { messages: [1, 2, 3, 4].map((i) => ({ body: i })) } });
  const pulled = json(await app.inject({ method: 'POST', url: '/v1/queues/jobs/pull', headers: W, payload: { max: 4 } })).messages;
  assert.equal(pulled.length, 4);
  const [a, b, c, d] = pulled;
  let res = await app.inject({ method: 'POST', url: '/v1/queues/jobs/messages/ack', headers: W, payload: { receipts: [{ id: a.id, leaseToken: a.leaseToken }, { id: b.id, leaseToken: a.leaseToken }, { id: 'msg_zzzzzz0123456789abcdef', leaseToken: a.leaseToken }] } });
  assert.equal(res.statusCode, 200, res.body);
  assert.deepEqual(json(res).results, [{ id: a.id, ok: true }, { id: b.id, ok: false, code: 'LEASE_LOST' }, { id: 'msg_zzzzzz0123456789abcdef', ok: false, code: 'MESSAGE_NOT_FOUND' }]);
  res = await app.inject({ method: 'POST', url: '/v1/queues/jobs/messages/nack', headers: W, payload: { receipts: [{ id: b.id, leaseToken: b.leaseToken }, { id: c.id, leaseToken: c.leaseToken }, { id: d.id, leaseToken: d.leaseToken }], delaySec: 5, error: 'downstream 503', dead: false } });
  assert.deepEqual(json(res).results.map((/** @type {{ ok: boolean, outcome?: string }} */ r) => [r.ok, r.outcome]), [[true, 'retry'], [true, 'retry'], [true, 'retry']]);
  assert.equal(store.get('jobs', c.id)?.last_error, 'downstream 503');
  assert.deepEqual([store.counters('jobs').acked, store.counters('jobs').nacked], [1, 3]);
  res = await app.inject({ method: 'POST', url: '/v1/queues/jobs/messages/nack', headers: W, payload: { receipts: [{ id: a.id, leaseToken: a.leaseToken }], dead: true } });
  assert.deepEqual(json(res).results, [{ id: a.id, ok: false, code: 'MESSAGE_NOT_FOUND' }], 'an acked message is gone');
  const many = Array.from({ length: 101 }, () => ({ id: a.id, leaseToken: a.leaseToken }));
  res = await app.inject({ method: 'POST', url: '/v1/queues/jobs/messages/ack', headers: W, payload: { receipts: many } });
  assert.deepEqual([res.statusCode, json(res).error.code], [413, 'BATCH_TOO_LARGE']);
  assert.equal((await app.inject({ method: 'POST', url: '/v1/queues/jobs/messages/ack', headers: bearer(READ_KEY), payload: { receipts: [{ id: a.id, leaseToken: a.leaseToken }] } })).statusCode, 403);
});

test('dead-letter queues: dead messages move with their origin, redrive back returns them, validation and delete protection', async (t) => {
  const clock = manualClock();
  const { app, service, store } = await buildApp(undefined, {}, clock.now);
  t.after(() => app.close());
  // Validation: must exist, not itself, no two-way pair.
  assert.equal(json(await app.inject({ method: 'PUT', url: '/v1/queues/jobs', headers: H, payload: { deadLetterQueue: 'jobs-dlq' } })).error.code, 'INVALID_ARGUMENT', 'missing DLQ');
  await app.inject({ method: 'PUT', url: '/v1/queues/jobs-dlq', headers: H, payload: {} });
  assert.equal(json(await app.inject({ method: 'PUT', url: '/v1/queues/jobs-dlq', headers: H, payload: { deadLetterQueue: 'jobs-dlq' } })).error.code, 'INVALID_ARGUMENT', 'itself');
  let res = await app.inject({ method: 'PUT', url: '/v1/queues/jobs', headers: H, payload: { maxAttempts: 2, backoffBaseSec: 0, backoffMaxSec: 0, deadLetterQueue: 'jobs-dlq', visibilitySec: 10 } });
  assert.equal(json(res).queue.deadLetterQueue, 'jobs-dlq');
  assert.equal(json(await app.inject({ method: 'PUT', url: '/v1/queues/jobs-dlq', headers: H, payload: { deadLetterQueue: 'jobs' } })).error.code, 'INVALID_ARGUMENT', 'no cycle');
  // Three ways to die: explicit nack dead, attempts used up, lease expiry on the last attempt.
  const ids = json(await app.inject({ method: 'POST', url: '/v1/queues/jobs/messages/batch', headers: W, payload: { messages: [{ body: 'nack' }, { body: 'attempts', dedupeKey: 'k1' }, { body: 'lease' }] } })).items.map((/** @type {{ message: { id: string } }} */ i) => i.message.id);
  let pulled = json(await app.inject({ method: 'POST', url: '/v1/queues/jobs/pull', headers: W, payload: { max: 3 } })).messages;
  res = await app.inject({ method: 'POST', url: `/v1/queues/jobs/messages/${ids[0]}/nack`, headers: W, payload: { leaseToken: pulled[0].leaseToken, dead: true, error: 'bad payload' } });
  assert.equal(res.statusCode, 200, 'a nack that moves the message to the DLQ still answers 200');
  assert.deepEqual([json(res).outcome, json(res).message.queue, json(res).message.meta.origin.reason, json(res).message.state], ['dead', 'jobs-dlq', 'nack', 'ready'], 'the answer shows the message where it is now');
  await app.inject({ method: 'POST', url: `/v1/queues/jobs/messages/${ids[1]}/nack`, headers: W, payload: { leaseToken: pulled[1].leaseToken, error: 'first' } });
  clock.advance(11_000);
  service.maintain();
  pulled = json(await app.inject({ method: 'POST', url: '/v1/queues/jobs/pull', headers: W, payload: { max: 3 } })).messages;
  assert.deepEqual(pulled.map((/** @type {{ id: string }} */ m) => m.id).sort(), [ids[1], ids[2]].sort());
  await app.inject({ method: 'POST', url: `/v1/queues/jobs/messages/${ids[1]}/nack`, headers: W, payload: { leaseToken: pulled.find((/** @type {{ id: string }} */ m) => m.id === ids[1]).leaseToken, error: 'second' } });
  clock.advance(11_000);
  service.maintain();
  // All three are now in the DLQ, ready, with their origin; none left as state dead in jobs.
  assert.equal(json(await app.inject({ url: '/v1/queues/jobs', headers: H })).depth.dead, 0);
  const dlq = json(await app.inject({ url: '/v1/queues/jobs-dlq/messages', headers: H })).items;
  assert.equal(dlq.length, 3);
  const byId = Object.fromEntries(dlq.map((/** @type {{ id: string }} */ m) => [m.id, m]));
  assert.deepEqual([byId[ids[0]].meta.origin.reason, byId[ids[1]].meta.origin.reason, byId[ids[2]].meta.origin.reason], ['nack', 'attempts', 'lease']);
  assert.deepEqual([byId[ids[0]].meta.origin.queue, byId[ids[0]].meta.origin.lastError, byId[ids[1]].meta.origin.attempts, byId[ids[1]].dedupeKey, byId[ids[1]].state, byId[ids[1]].attempts], ['jobs', 'bad payload', 2, null, 'ready', 0]);
  assert.deepEqual([store.counters('jobs').dead, store.counters('jobs-dlq').dead_lettered], [3, 3]);
  // The same id lives on: the origin queue no longer knows it.
  assert.equal((await app.inject({ url: `/v1/queues/jobs/messages/${ids[0]}`, headers: H })).statusCode, 404);
  // A consumer of the DLQ sees the payload unchanged.
  const fromDlq = json(await app.inject({ method: 'POST', url: '/v1/queues/jobs-dlq/pull', headers: W, payload: { max: 1 } })).messages[0];
  assert.equal(fromDlq.body, 'nack');
  await app.inject({ method: 'POST', url: `/v1/queues/jobs-dlq/messages/${fromDlq.id}/nack`, headers: W, payload: { leaseToken: fromDlq.leaseToken, delaySec: 0 } });
  // Redrive back: ids or all; attempts reset, origin becomes redrivenFrom.
  res = await app.inject({ method: 'POST', url: '/v1/queues/jobs-dlq/redrive', headers: H, payload: { ids: [ids[0]], back: true } });
  assert.deepEqual(json(res), { redriven: 1, skipped: 0 });
  const back = json(await app.inject({ url: `/v1/queues/jobs/messages/${ids[0]}`, headers: H })).message;
  assert.deepEqual([back.state, back.attempts, back.meta, back.lastError], ['ready', 0, { redrivenFrom: 'jobs-dlq' }, null]);
  assert.equal(store.counters('jobs').redriven, 1);
  res = await app.inject({ method: 'POST', url: '/v1/queues/jobs-dlq/redrive', headers: H, payload: { all: true, back: true } });
  assert.deepEqual(json(res), { redriven: 2, skipped: 0 });
  assert.equal(json(await app.inject({ url: '/v1/queues/jobs-dlq', headers: H })).depth.ready, 0);
  // Plain redrive (no back) on a queue without in-table dead letters does nothing.
  assert.deepEqual(json(await app.inject({ method: 'POST', url: '/v1/queues/jobs/redrive', headers: H, payload: { all: true } })), { redriven: 0, skipped: 0 });
  // Deleting the DLQ is refused while queues use it; force detaches them.
  res = await app.inject({ method: 'DELETE', url: '/v1/queues/jobs-dlq', headers: H });
  assert.deepEqual([res.statusCode, json(res).error.code, json(res).error.details.users], [409, 'QUEUE_NOT_EMPTY', ['jobs']]);
  assert.equal((await app.inject({ method: 'DELETE', url: '/v1/queues/jobs-dlq?force=true', headers: H })).statusCode, 204);
  assert.equal(json(await app.inject({ url: '/v1/queues/jobs', headers: H })).queue.deadLetterQueue, null);
  // Without a DLQ, dying stays in place (the pre-1.38 behaviour).
  pulled = json(await app.inject({ method: 'POST', url: '/v1/queues/jobs/pull', headers: W, payload: { max: 1 } })).messages;
  await app.inject({ method: 'POST', url: `/v1/queues/jobs/messages/${pulled[0].id}/nack`, headers: W, payload: { leaseToken: pulled[0].leaseToken, dead: true } });
  assert.equal(store.get('jobs', pulled[0].id)?.state, 'dead');
});

test('dead-letter queues: TTL expiry moves to the DLQ with reason expired; a full DLQ leaves the message dead in place; ops.queue.dead_letter counts moves', async (t) => {
  const clock = manualClock();
  /** @type {{ type: string, data: any }[]} */
  const published = [];
  const { app, service, store } = await buildApp(undefined, {}, clock.now);
  service.publisher = /** @type {any} */ ({ publish: (/** @type {string} */ type, /** @type {any} */ data) => published.push({ type, data }) });
  t.after(() => app.close());
  await app.inject({ method: 'PUT', url: '/v1/queues/dlq', headers: H, payload: { maxDepth: 1 } });
  await app.inject({ method: 'PUT', url: '/v1/queues/jobs', headers: H, payload: { deadLetterQueue: 'dlq', defaultTtlSec: 5, maxAttempts: 1 } });
  service.maintain(); // baseline for the dead-letter announcements
  const [a, b] = json(await app.inject({ method: 'POST', url: '/v1/queues/jobs/messages/batch', headers: W, payload: { messages: [{ body: 1 }, { body: 2 }] } })).items.map((/** @type {{ message: { id: string } }} */ i) => i.message);
  clock.advance(6_000);
  assert.equal(service.maintain().ttlExpired, 2);
  assert.deepEqual([store.get('dlq', a.id)?.state, store.get('jobs', b.id)?.state], ['ready', 'dead'], 'the first fills the DLQ (maxDepth 1); the second is dead in place');
  assert.deepEqual(JSON.parse(/** @type {string} */ (store.get('dlq', a.id)?.meta)).origin.reason, 'expired');
  assert.deepEqual(published.map((p) => [p.type, p.data.queue, p.data.count]), [['ops.queue.dead_letter', 'jobs', 2]]);
  // A dying message with a full DLQ stays dead in jobs.
  const c = json(await app.inject({ method: 'POST', url: '/v1/queues/jobs/messages', headers: W, payload: { body: 3, ttlSec: 0 } })).message;
  const [pulled] = json(await app.inject({ method: 'POST', url: '/v1/queues/jobs/pull', headers: W, payload: { max: 1 } })).messages;
  assert.equal(pulled.id, c.id);
  await app.inject({ method: 'POST', url: `/v1/queues/jobs/messages/${c.id}/nack`, headers: W, payload: { leaseToken: pulled.leaseToken, error: 'boom' } });
  assert.equal(store.get('jobs', c.id)?.state, 'dead');
  service.maintain();
  assert.deepEqual(published.at(-1)?.data, { queue: 'jobs', count: 1, dead: 2 });
});

test('maxDepth: 429 QUEUE_FULL with depth details per queue and for MAX_QUEUE_DEPTH; 0 = unlimited', async (t) => {
  const { app } = await buildApp({ MAX_QUEUE_DEPTH: '3' });
  t.after(() => app.close());
  await app.inject({ method: 'PUT', url: '/v1/queues/small', headers: H, payload: { maxDepth: 2 } });
  await app.inject({ method: 'PUT', url: '/v1/queues/big', headers: H, payload: {} });
  await app.inject({ method: 'POST', url: '/v1/queues/small/messages/batch', headers: W, payload: { messages: [{ body: 1 }, { body: 2 }] } });
  let res = await app.inject({ method: 'POST', url: '/v1/queues/small/messages', headers: W, payload: { body: 3 } });
  assert.deepEqual([res.statusCode, json(res).error.code, json(res).error.details], [429, 'QUEUE_FULL', { depth: 2, limit: 2 }]);
  await app.inject({ method: 'POST', url: '/v1/queues/big/messages/batch', headers: W, payload: { messages: [{ body: 1 }, { body: 2 }, { body: 3 }] } });
  res = await app.inject({ method: 'POST', url: '/v1/queues/big/messages', headers: W, payload: { body: 4 } });
  assert.deepEqual([res.statusCode, json(res).error.code, json(res).error.details], [429, 'QUEUE_FULL', { depth: 3, limit: 3 }]);
  const list = json(await app.inject({ url: '/v1/queues', headers: H })).items;
  assert.deepEqual(list.map((/** @type {{ name: string, maxDepth: number }} */ q) => [q.name, q.maxDepth]), [['big', 0], ['small', 2]]);
});

test('push: a queue retry policy and timeout of its own; histograms on /metrics; timeout bounded by PUSH_MAX_TIMEOUT_MS', async (t) => {
  /** @type {{ path: string }[]} */
  const seen = [];
  let status = 500;
  const server = createServer((req, res) => { seen.push({ path: req.url ?? '' }); req.on('data', () => {}); req.on('end', () => { res.writeHead(status).end(); }); });
  await new Promise((r) => server.listen(0, '127.0.0.1', () => r(null)));
  const url = `http://127.0.0.1:${/** @type {import('node:net').AddressInfo} */ (server.address()).port}/hook`;
  t.after(() => { server.closeAllConnections(); server.close(); });
  const config = Config.fromEnv(testEnv({ PUSH_SECRETS_KEY: 'ab'.repeat(32), PUSH_ALLOW_HTTP: 'true', PUSH_ALLOW_PRIVATE: 'true', PUSH_ALLOWED_HOSTS: '127.0.0.1', PUSH_TIMEOUT_MS: '2000', PUSH_MAX_TIMEOUT_MS: '5000' }));
  const p = /** @type {import('../src/types.js').PushConfig} */ (config.push);
  const db = new Database(':memory:');
  const store = new QueueStore(db);
  const push = { guard: new NetGuard({ allowHttp: true, allowPrivate: true, allowedHosts: ['127.0.0.1'] }), box: new SecretBox(p.secretsKey) };
  const service = new QueueService({ db, store, limits: config.limits, push });
  service.pushMaxTimeoutMs = p.maxTimeoutMs;
  const pusher = new Pusher({ service, guard: push.guard, box: push.box, options: { timeoutMs: p.timeoutMs, intervalMs: 50 }, log: { warn: () => {}, error: () => {} } });
  const app = await new QueueApi({ config, service, db, version: '0.0.0', pusher }).build();
  t.after(() => app.close());
  t.after(() => pusher.stop());
  // Pull settings say 5 attempts; the push policy says 2 with no backoff.
  let res = await app.inject({ method: 'PUT', url: '/v1/queues/flaky', headers: H, payload: { maxAttempts: 5, push: { url, secret: 's'.repeat(40), retry: { maxAttempts: 2, backoffBaseSec: 0, backoffCapSec: 0 }, timeoutMs: 3000 } } });
  assert.equal(res.statusCode, 201, res.body);
  assert.deepEqual(json(res).queue.push, { url, concurrency: 1, retry: { maxAttempts: 2, backoffBaseSec: 0, backoffCapSec: 0 }, timeoutMs: 3000 });
  assert.equal(json(await app.inject({ method: 'PUT', url: '/v1/queues/flaky', headers: H, payload: { push: { url, timeoutMs: 5001 } } })).error.code, 'INVALID_ARGUMENT', 'above PUSH_MAX_TIMEOUT_MS');
  assert.equal(json(await app.inject({ method: 'PUT', url: '/v1/queues/flaky', headers: H, payload: { push: { url, retry: { maxAttempts: 2, backoffBaseSec: 10, backoffCapSec: 5 } } } })).error.code, 'INVALID_ARGUMENT', 'cap below base');
  pusher.start();
  const sent = json(await app.inject({ method: 'POST', url: '/v1/queues/flaky/messages', headers: W, payload: { body: 1 } })).message;
  for (let i = 0; i < 300 && store.get('flaky', sent.id)?.state !== 'dead'; i++) await new Promise((r) => setTimeout(r, 10));
  assert.equal(store.get('flaky', sent.id)?.state, 'dead');
  assert.equal(seen.length, 2, 'two push attempts, not the five of the pull settings');
  // Policy kept when omitted, cleared with null, then the pull settings rule the push path again.
  res = await app.inject({ method: 'PUT', url: '/v1/queues/flaky', headers: H, payload: { push: { url, concurrency: 2 } } });
  assert.deepEqual(json(res).queue.push.retry, { maxAttempts: 2, backoffBaseSec: 0, backoffCapSec: 0 });
  res = await app.inject({ method: 'PUT', url: '/v1/queues/flaky', headers: H, payload: { push: { url, retry: null, timeoutMs: null } } });
  assert.deepEqual([json(res).queue.push.retry, json(res).queue.push.timeoutMs], [null, null]);
  status = 200;
  await app.inject({ method: 'POST', url: '/v1/queues/flaky/messages', headers: W, payload: { body: 2 } });
  for (let i = 0; i < 300 && pusher.counters.delivered < 1; i++) await new Promise((r) => setTimeout(r, 10));
  const metrics = (await app.inject({ url: '/metrics', headers: bearer(READ_KEY) })).body;
  assert.match(metrics, /queue_push_duration_seconds_bucket\{queue="flaky",le="\+Inf"\} 3/);
  assert.match(metrics, /queue_push_duration_seconds_count\{queue="flaky"\} 3/);
  assert.match(metrics, /queue_push_lag_seconds_bucket\{queue="flaky",le="0.1"\} 3/, 'messages were pushed within 100 ms of becoming due');
  assert.match(metrics, /queue_push_lag_seconds_sum\{queue="flaky"\} /);
  assert.deepEqual(json(await app.inject({ url: '/v1/info' })).capabilities.slice(-6), ['batch-ack', 'dead-letter-queues', 'max-depth', 'push', 'push-retry'].length === 5 ? ['ttl', 'batch-ack', 'dead-letter-queues', 'max-depth', 'push', 'push-retry'] : []);
});

test('Security: a queue-scoped admin cannot route dead letters into, or redrive them back into, queues outside its scope', async (t) => {
  const { app, store } = await buildApp();
  t.after(() => app.close());
  const S = bearer(SCOPED_ADMIN_KEY);
  await app.inject({ method: 'PUT', url: '/v1/queues/other', headers: H, payload: {} });
  await app.inject({ method: 'PUT', url: '/v1/queues/other-dlq', headers: H, payload: {} });
  await app.inject({ method: 'PUT', url: '/v1/queues/emails-dlq', headers: S, payload: {} });
  // Routing into a queue outside the scope is refused like touching it directly; inside the scope it works.
  let res = await app.inject({ method: 'PUT', url: '/v1/queues/emails', headers: S, payload: { deadLetterQueue: 'other' } });
  assert.deepEqual([res.statusCode, json(res).error.code], [403, 'FORBIDDEN']);
  assert.equal(store.queue('emails'), undefined, 'nothing was created');
  res = await app.inject({ method: 'PUT', url: '/v1/queues/emails', headers: S, payload: { deadLetterQueue: 'emails-dlq', maxAttempts: 1 } });
  assert.equal(res.statusCode, 201, res.body);
  // A dead letter from an out-of-scope queue lands in the scoped admin's DLQ (configured by a full admin).
  await app.inject({ method: 'PUT', url: '/v1/queues/other', headers: H, payload: { deadLetterQueue: 'emails-dlq', maxAttempts: 1 } });
  const [m] = json(await app.inject({ method: 'POST', url: '/v1/queues/other/messages/batch', headers: W, payload: { messages: [{ body: 'x' }] } })).items.map((/** @type {{ message: object }} */ i) => i.message);
  const [pulled] = json(await app.inject({ method: 'POST', url: '/v1/queues/other/pull', headers: W, payload: { max: 1 } })).messages;
  await app.inject({ method: 'POST', url: `/v1/queues/other/messages/${m.id}/nack`, headers: W, payload: { leaseToken: pulled.leaseToken, error: 'boom' } });
  const own = json(await app.inject({ method: 'POST', url: '/v1/queues/emails/messages', headers: W, payload: { body: 'y' } })).message;
  const [p2] = json(await app.inject({ method: 'POST', url: '/v1/queues/emails/pull', headers: W, payload: { max: 1 } })).messages;
  await app.inject({ method: 'POST', url: `/v1/queues/emails/messages/${own.id}/nack`, headers: W, payload: { leaseToken: p2.leaseToken, dead: true } });
  assert.deepEqual([store.get('emails-dlq', m.id)?.state, store.get('emails-dlq', own.id)?.state], ['ready', 'ready']);
  // Redrive back with the scoped key: the message bound for "other" is skipped, its own goes home.
  res = await app.inject({ method: 'POST', url: '/v1/queues/emails-dlq/redrive', headers: S, payload: { all: true, back: true } });
  assert.deepEqual([res.statusCode, json(res)], [200, { redriven: 1, skipped: 1 }]);
  assert.deepEqual([store.get('emails-dlq', m.id)?.state, store.get('emails', own.id)?.state], ['ready', 'ready']);
  // A full admin sends the rest home.
  res = await app.inject({ method: 'POST', url: '/v1/queues/emails-dlq/redrive', headers: H, payload: { all: true, back: true } });
  assert.deepEqual(json(res), { redriven: 1, skipped: 0 });
  assert.equal(store.get('other', m.id)?.state, 'ready');
});

test('redrive drops the TTL: a message redriven after its deadline is delivered instead of being swept away', async (t) => {
  const clock = manualClock();
  const { app, service, store } = await buildApp(undefined, {}, clock.now);
  t.after(() => app.close());
  await app.inject({ method: 'PUT', url: '/v1/queues/jobs', headers: H, payload: { maxAttempts: 1, defaultTtlSec: 60 } });
  /** @type {string[]} */ const ids = [];
  for (const body of ['one', 'two', 'three']) ids.push(json(await app.inject({ method: 'POST', url: '/v1/queues/jobs/messages', headers: W, payload: { body } })).message.id);
  for (const m of json(await app.inject({ method: 'POST', url: '/v1/queues/jobs/pull', headers: W, payload: { max: 10 } })).messages) await app.inject({ method: 'POST', url: `/v1/queues/jobs/messages/${m.id}/nack`, headers: W, payload: { leaseToken: m.leaseToken } });
  clock.advance(3_600_000);
  assert.equal(service.maintain().ttlExpired, 0, 'dead messages do not follow the TTL');
  assert.equal(json(await app.inject({ method: 'POST', url: '/v1/queues/jobs/redrive', headers: H, payload: { ids: [ids[0]] } })).redriven, 1);
  assert.equal(service.maintain().ttlExpired, 0);
  assert.equal(json(await app.inject({ method: 'POST', url: '/v1/queues/jobs/redrive', headers: H, payload: { all: true } })).redriven, 2);
  assert.equal(service.maintain().ttlExpired, 0);
  assert.equal(store.counters('jobs').ttl_expired ?? 0, 0);
  const back = json(await app.inject({ method: 'POST', url: '/v1/queues/jobs/pull', headers: W, payload: { max: 10 } })).messages;
  assert.deepEqual(back.map((/** @type {any} */ m) => [m.id, m.attempts]).sort(), ids.map((id) => [id, 1]).sort());
  assert.equal(json(await app.inject({ url: `/v1/queues/jobs/messages/${ids[0]}`, headers: H })).message.expiresAt, null);
});
