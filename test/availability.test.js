import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { once } from 'node:events';
import { request } from 'node:http';
import { test } from 'node:test';
import { NetGuard } from '@atc-web/atc-service-core/http';
import { SecretBox } from '@atc-web/atc-service-core/secrets';
import { Database } from '../src/db.js';
import { Pusher } from '../src/domain/pusher.js';
import { RW_KEY, bearer, buildApp, manualClock, testService } from './helpers.js';

/** A service with push on and a pusher whose deliveries are only recorded. */
function withPusher() {
  const clock = manualClock();
  const t = testService({}, clock.now);
  const guard = new NetGuard({ allowHttp: true, allowPrivate: true, allowedHosts: ['127.0.0.1'] });
  const box = new SecretBox(randomBytes(32));
  t.service.push = { guard, box };
  /** @type {string[]} */
  const sent = [];
  /** @type {string[]} */
  const errors = [];
  const pusher = new Pusher({
    service: t.service, guard, box, options: { timeoutMs: 1000, intervalMs: 3_600_000 },
    log: { warn: () => {}, error: (_o, msg) => { errors.push(msg); } },
    transport: async (_target, _method, _headers, body) => { sent.push(JSON.parse(body).body); },
  });
  t.service.putQueue('dead-push', { push: { url: 'http://127.0.0.1:9/hook', secret: 's'.repeat(40) } }, 'ops');
  return { ...t, clock, pusher, sent, errors };
}

test('a push queue as dead-letter queue gets what a nack, a lease and a TTL send there, and maintenance goes on', async () => {
  const { service, store, clock, pusher, sent, errors } = withPusher();
  service.putQueue('work', { deadLetterQueue: 'dead-push', maxAttempts: 1, visibilitySec: 1 }, 'ops');
  service.putQueue('other', { visibilitySec: 1 }, 'ops');
  pusher.start();
  const settle = async () => { await Promise.allSettled([...pusher.pending]); };

  service.enqueue('work', [{ body: 'nacked' }], 'app');
  const [m] = await service.pull('work', {});
  assert.equal(service.nack('work', m.id, /** @type {string} */ (m.lease_token), {}), 'dead');
  await settle();

  service.enqueue('work', [{ body: 'lease' }], 'app');
  service.enqueue('other', [{ body: 'x' }], 'app');
  await service.pull('work', {});
  await service.pull('other', {});
  clock.advance(5_000);
  service.enqueue('work', [{ body: 'ttl', ttlSec: 1 }], 'app');
  clock.advance(2_000);
  const r = service.maintain();
  assert.deepEqual([r.retried, r.buried, r.ttlExpired], [1, 1, 1]);
  await settle();
  assert.deepEqual(sent.sort(), ['lease', 'nacked', 'ttl']);
  assert.deepEqual([store.depth('work'), store.depth('dead-push'), errors], [0, 0, []]);
  await pusher.stop();
});

test('redrive into push queues, back or in place, starts their delivery at once', async () => {
  const { service, clock, pusher, sent } = withPusher();
  service.putQueue('dlq', {}, 'ops');
  service.putQueue('dead-push', { deadLetterQueue: 'dlq' }, 'ops');
  service.enqueue('dead-push', [{ body: 'expired', ttlSec: 1 }], 'app');
  clock.advance(1_000);
  service.maintain();
  pusher.start();
  assert.deepEqual(service.redrive('dlq', null, { back: true }), { redriven: 1, skipped: 0 });
  await Promise.allSettled([...pusher.pending]);
  assert.deepEqual(sent, ['expired']);
  await pusher.stop();
});

test('nobody hears of messages whose transaction is rolled back, and a pusher that cannot start fails no enqueue', () => {
  const { service, store, db, pusher, errors } = withPusher();
  /** @type {string[]} */
  const heard = [];
  service.enqueued.on('queue', (q) => heard.push(q));
  assert.throws(() => service.enqueue('dead-push', [{ body: 1 }, { body: 2, delaySec: 5, ttlSec: 5 }], 'app'), { code: 'INVALID_ARGUMENT' });
  assert.deepEqual([heard, store.depth('dead-push')], [[], 0]);
  service.enqueued.on('queue', pusher.onWake);
  pusher.stopped = false;
  const claim = store.claim;
  store.claim = () => { throw new Error('database is locked'); };
  assert.equal(service.enqueue('dead-push', [{ body: 3 }], 'app').length, 1);
  store.claim = claim;
  assert.deepEqual([heard, store.depth('dead-push'), errors.length], [['dead-push'], 1, 1]);
  db.close();
});

test('a long-poll whose client left leases nothing any more', async (t) => {
  const { app, service, store } = await buildApp();
  t.after(() => app.close());
  service.putQueue('jobs', {}, 'ops');
  const connected = once(app.server, 'connection');
  await app.listen({ port: 0, host: '127.0.0.1' });
  const { port } = /** @type {import('node:net').AddressInfo} */ (app.server.address());
  const client = request({ port, host: '127.0.0.1', method: 'POST', path: '/v1/queues/jobs/pull', headers: { ...bearer(RW_KEY), 'content-type': 'application/json' } });
  client.on('error', () => {});
  client.end(JSON.stringify({ waitSec: 20 }));
  const [socket] = await connected;
  while (service.wake.listenerCount('jobs') === 0) await new Promise((r) => setImmediate(r));
  const closed = once(socket, 'close');
  client.destroy();
  await closed;
  const [{ message }] = service.enqueue('jobs', [{ body: 'for someone else' }], 'app');
  await new Promise((r) => setImmediate(r));
  assert.deepEqual([store.get('jobs', message.id)?.state, store.get('jobs', message.id)?.attempts], ['ready', 0]);
  const other = await app.inject({ method: 'POST', url: '/v1/queues/jobs/pull', headers: bearer(RW_KEY), payload: {} });
  assert.equal(other.json().messages.length, 1);
});

test('a message past its TTL is not handed out before the sweep, nor does it swallow a new one with its dedupe key', async () => {
  const clock = manualClock();
  const { service, store } = testService({}, clock.now);
  service.putQueue('jobs', {}, 'ops');
  const [old] = service.enqueue('jobs', [{ body: 'old', ttlSec: 10, dedupeKey: 'k' }], 'app');
  clock.advance(9_999);
  assert.equal(service.enqueue('jobs', [{ body: 'same', dedupeKey: 'k' }], 'app')[0].deduplicated, true);
  clock.advance(1);
  assert.deepEqual(await service.pull('jobs', {}), []);
  const [fresh] = service.enqueue('jobs', [{ body: 'new', dedupeKey: 'k' }], 'app');
  assert.equal(fresh.deduplicated, false);
  assert.equal(store.get('jobs', old.message.id), undefined);
  assert.deepEqual((await service.pull('jobs', { max: 10 })).map((m) => m.body), ['"new"']);
  assert.equal(store.counters('jobs').ttl_expired, 1);
});

test('depth and dead counts follow every way a message changes, and no count reads the messages', async () => {
  const clock = manualClock();
  const { service, store, db } = testService({}, clock.now);
  service.putQueue('dlq', {}, 'ops');
  service.putQueue('jobs', { deadLetterQueue: 'dlq', maxAttempts: 1, visibilitySec: 1 }, 'ops');
  service.putQueue('plain', { maxAttempts: 1 }, 'ops');
  const check = (/** @type {string} */ step) => {
    const real = new Map(/** @type {any[]} */ (db.prepare('SELECT queue, COUNT(*) AS n, SUM(state = \'dead\') AS dead FROM messages GROUP BY queue').all()).map((r) => [r.queue, r]));
    for (const q of ['dlq', 'jobs', 'plain']) assert.deepEqual([store.depth(q), store.deadCounts().get(q) ?? 0], [real.get(q)?.n ?? 0, real.get(q)?.dead ?? 0], `${step}: ${q}`);
  };
  service.enqueue('jobs', [{ body: 1 }, { body: 2, ttlSec: 5 }, { body: 3 }, { body: 4, delaySec: 60 }], 'app');
  service.enqueue('plain', [{ body: 1 }, { body: 2 }], 'app');
  check('enqueue');
  const [a, b] = await service.pull('jobs', { max: 2 });
  check('pull');
  service.ack('jobs', a.id, /** @type {string} */ (a.lease_token));
  service.nack('jobs', b.id, /** @type {string} */ (b.lease_token), {});
  check('ack and nack');
  const [p] = await service.pull('plain', {});
  service.nack('plain', p.id, /** @type {string} */ (p.lease_token), {});
  check('dead in place');
  await service.pull('jobs', {});
  clock.advance(6_000);
  service.maintain();
  check('maintenance');
  const i = service.stats().items.find((x) => x.queue.name === 'jobs');
  assert.deepEqual([i?.ready, i?.delayed, i?.leased, i?.dead], [0, 1, 0, 0]);
  service.redrive('plain', null);
  service.redrive('dlq', null, { back: true });
  check('redrive');
  service.purge('jobs', 'all');
  check('purge');
  service.deleteQueue('plain', true);
  check('delete');
  assert.equal(/** @type {any} */ (db.prepare("SELECT COUNT(*) AS n FROM message_counts WHERE queue = 'plain'").get()).n, 0);

  const plan = (/** @type {string} */ sql) => /** @type {any[]} */ (db.prepare(`EXPLAIN QUERY PLAN ${sql}`).all()).map((r) => r.detail).join('; ');
  for (const s of [store.stmt.depth, store.stmt.counts]) assert.doesNotMatch(plan(s.sourceSQL), /\bmessages\b/);
  assert.match(plan(store.stmt.purgeDead.sourceSQL), /messages_dead/);
});

test('migration 4 counts the messages already there', async (t) => {
  const { mkdtempSync, rmSync } = await import('node:fs');
  const { tmpdir } = await import('node:os');
  const { join } = await import('node:path');
  const dir = mkdtempSync(join(tmpdir(), 'queue-v4-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  class V3 extends Database { static MIGRATIONS = Database.MIGRATIONS.slice(0, 3); }
  const old = new V3(join(dir, 'q.db'));
  old.raw.exec(`INSERT INTO queues (name, visibility_sec, max_attempts, backoff_base_sec, backoff_max_sec, created_by, created_at, updated_at) VALUES ('q', 30, 5, 5, 900, 'x', 0, 0);
    INSERT INTO messages (id, queue, body, state, available_at, enqueued_by, enqueued_at) VALUES ('a', 'q', '1', 'ready', 0, 'x', 0), ('b', 'q', '1', 'ready', 0, 'x', 0), ('c', 'q', '1', 'dead', 0, 'x', 0);`);
  old.close();
  const db = new Database(join(dir, 'q.db'));
  assert.deepEqual(db.prepare('SELECT state, n FROM message_counts ORDER BY state').all().map((r) => ({ ...r })), [{ state: 'dead', n: 1 }, { state: 'ready', n: 2 }]);
  db.close();
});
