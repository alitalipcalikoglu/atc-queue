import assert from 'node:assert/strict';
import { test } from 'node:test';
import { QueueError } from '../src/domain/errors.js';
import { QueueStore } from '../src/store/queue-store.js';
import { manualClock, testService } from './helpers.js';

/** @param {string} code */
const fails = (code) => (/** @type {unknown} */ e) => e instanceof QueueError && e.code === code;

test('queues: create with defaults, update keeps unspecified fields, validation, limits, delete', () => {
  const { service } = testService({ MAX_QUEUES: '2' });
  const { queue, created } = service.putQueue('emails', { description: 'Outbound mail' }, 'console');
  assert.deepEqual([created, queue.visibility_sec, queue.max_attempts, queue.backoff_base_sec, queue.backoff_max_sec, queue.paused], [true, 30, 5, 5, 900, 0]);
  const again = service.putQueue('emails', { maxAttempts: 3 }, 'x');
  assert.deepEqual([again.created, again.queue.max_attempts, again.queue.description, again.queue.created_by], [false, 3, 'Outbound mail', 'console']);
  assert.throws(() => service.putQueue('Emails', {}, 'x'), fails('INVALID_ARGUMENT'));
  assert.throws(() => service.putQueue('emails', { backoffBaseSec: 100, backoffMaxSec: 10 }, 'x'), fails('INVALID_ARGUMENT'));
  service.putQueue('b', {}, 'x');
  assert.throws(() => service.putQueue('c', {}, 'x'), fails('LIMIT_EXCEEDED'));
  service.enqueue('b', [{ body: 1 }], 'x');
  assert.throws(() => service.deleteQueue('b', false), fails('QUEUE_NOT_EMPTY'));
  service.deleteQueue('b', true);
  assert.throws(() => service.queue('b'), fails('QUEUE_NOT_FOUND'));
});

test('enqueue/pull: priority, then due time, then order; delays; dedupe; size and depth caps', async () => {
  const clock = manualClock();
  const { service } = testService({ MAX_MESSAGE_BYTES: '256', MAX_QUEUE_DEPTH: '6' }, clock.now);
  service.putQueue('jobs', {}, 'x');
  service.enqueue('jobs', [{ body: 'low' }, { body: 'high', priority: 5 }, { body: 'later', delaySec: 60 }, { body: 'mid', priority: 1 }], 'app');
  const [dup] = service.enqueue('jobs', [{ body: 'a', dedupeKey: 'order-1' }], 'app');
  const [dup2] = service.enqueue('jobs', [{ body: 'b', dedupeKey: 'order-1' }], 'app');
  assert.deepEqual([dup.deduplicated, dup2.deduplicated, dup2.message.id, JSON.parse(dup2.message.body)], [false, true, dup.message.id, 'a'], 'same dedupe key returns the first message');
  assert.throws(() => service.enqueue('jobs', [{ body: 'x'.repeat(300) }], 'app'), fails('MESSAGE_TOO_LARGE'));
  service.enqueue('jobs', [{ body: 'six' }], 'app');
  assert.throws(() => service.enqueue('jobs', [{ body: 'seven' }], 'app'), fails('QUEUE_FULL'));
  const got = await service.pull('jobs', { max: 10 });
  assert.deepEqual(got.map((m) => JSON.parse(m.body)), ['high', 'mid', 'low', 'a', 'six'], 'delayed message not delivered yet');
  assert.ok(got.every((m) => m.attempts === 1 && m.lease_token && m.lease_until === clock.t + 30_000));
  assert.deepEqual(await service.pull('jobs', { max: 10 }), [], 'leased messages are invisible');
  clock.advance(60_000);
  service.maintain();
  const next = await service.pull('jobs', { max: 10 });
  assert.ok(next.some((m) => JSON.parse(m.body) === 'later'), 'delay passed');
});

test('ack, extend, nack with backoff, dead-letter after max attempts, lease loss fencing', async () => {
  const clock = manualClock();
  const { service, store } = testService(undefined, clock.now);
  service.putQueue('mail', { maxAttempts: 2, backoffBaseSec: 10, backoffMaxSec: 60 }, 'x');
  const [{ message }] = service.enqueue('mail', [{ body: { to: 'a@b.co' } }], 'app');
  let [m] = await service.pull('mail', {});
  assert.throws(() => service.ack('mail', m.id, '00000000-0000-0000-0000-000000000000'), fails('LEASE_LOST'));
  const until = service.extend('mail', m.id, /** @type {string} */ (m.lease_token), 120);
  assert.equal(until, clock.t + 120_000);
  assert.equal(service.nack('mail', m.id, /** @type {string} */ (m.lease_token), { error: 'smtp 451' }), 'retry');
  let row = /** @type {any} */ (store.get('mail', message.id));
  assert.deepEqual([row.state, row.available_at - clock.t, row.last_error], ['ready', 10_000, 'smtp 451'], 'first backoff = base');
  assert.throws(() => service.ack('mail', m.id, /** @type {string} */ (m.lease_token)), fails('LEASE_LOST'), 'old token is dead after nack');
  clock.advance(10_000);
  [m] = await service.pull('mail', {});
  assert.equal(m.attempts, 2);
  assert.equal(service.nack('mail', m.id, /** @type {string} */ (m.lease_token), {}), 'dead', 'attempts used up');
  assert.equal(store.get('mail', message.id)?.state, 'dead');
  assert.equal(service.redrive('mail', [message.id]).redriven, 1);
  row = /** @type {any} */ (store.get('mail', message.id));
  assert.deepEqual([row.state, row.attempts, row.last_error], ['ready', 0, null]);
  [m] = await service.pull('mail', {});
  service.ack('mail', m.id, /** @type {string} */ (m.lease_token));
  assert.equal(store.get('mail', message.id), undefined, 'acked = deleted');
  assert.throws(() => service.ack('mail', m.id, /** @type {string} */ (m.lease_token)), fails('MESSAGE_NOT_FOUND'));
  assert.deepEqual(store.counters('mail'), { enqueued: 1, delivered: 3, nacked: 1, dead: 1, redriven: 1, acked: 1 });
  const [{ message: d }] = service.enqueue('mail', [{ body: 'poison' }], 'app');
  [m] = await service.pull('mail', {});
  assert.equal(service.nack('mail', m.id, /** @type {string} */ (m.lease_token), { dead: true, error: 'bad payload' }), 'dead', 'consumer can dead-letter at once');
  assert.equal(store.get('mail', d.id)?.last_error, 'bad payload');
});

test('expired leases are redelivered with backoff, then dead-lettered; old consumers are fenced', async () => {
  const clock = manualClock();
  const { service, store } = testService(undefined, clock.now);
  service.putQueue('jobs', { maxAttempts: 2, visibilitySec: 5, backoffBaseSec: 0 }, 'x');
  const [{ message }] = service.enqueue('jobs', [{ body: 1 }], 'app');
  const [first] = await service.pull('jobs', {});
  clock.advance(6_000);
  assert.deepEqual(service.maintain(), { retried: 1, buried: 0, ttlExpired: 0, expired: 0 });
  assert.throws(() => service.ack('jobs', first.id, /** @type {string} */ (first.lease_token)), fails('LEASE_LOST'), 'consumer that lost its lease cannot ack');
  const [second] = await service.pull('jobs', {});
  assert.equal(second.attempts, 2);
  clock.advance(6_000);
  assert.deepEqual(service.maintain(), { retried: 0, buried: 1, ttlExpired: 0, expired: 0 });
  assert.equal(store.get('jobs', message.id)?.state, 'dead');
  assert.equal(service.redrive('jobs', null).redriven, 1, 'redrive all');
});

test('long-poll waits for a message, pause holds deliveries, purge, delete, dead retention', async () => {
  const { service, store } = testService({ DEAD_RETENTION_DAYS: '1' });
  service.putQueue('jobs', {}, 'x');
  setTimeout(() => service.enqueue('jobs', [{ body: 'late' }], 'app'), 300);
  const t0 = Date.now();
  const got = await service.pull('jobs', { waitSec: 3 });
  assert.equal(got.length, 1);
  assert.ok(Date.now() - t0 >= 250 && Date.now() - t0 < 2_000);
  const ac = new AbortController();
  setTimeout(() => ac.abort(), 100);
  const t1 = Date.now();
  assert.deepEqual(await service.pull('jobs', { waitSec: 5 }, ac.signal), []);
  assert.ok(Date.now() - t1 < 1_000, 'client disconnect ends the long-poll');
  service.putQueue('jobs', { paused: true }, 'x');
  service.enqueue('jobs', [{ body: 'held' }], 'app');
  assert.deepEqual(await service.pull('jobs', {}), []);
  service.putQueue('jobs', { paused: false }, 'x');
  const [h] = await service.pull('jobs', {});
  assert.throws(() => service.deleteMessage('jobs', h.id), fails('INVALID_STATE'), 'leased messages cannot be deleted');
  service.nack('jobs', h.id, /** @type {string} */ (h.lease_token), { dead: true });
  const [{ message: r }] = service.enqueue('jobs', [{ body: 'r' }], 'app');
  service.deleteMessage('jobs', r.id);
  assert.equal(service.purge('jobs', 'dead'), 1);
  service.enqueue('jobs', [{ body: 1 }, { body: 2 }], 'app');
  assert.equal(service.purge('jobs', 'all'), 3, 'including the leased one from the first pull');
  assert.equal(QueueStore.backoffMs(4, 5, 900), 40_000);
  assert.equal(QueueStore.backoffMs(20, 5, 900), 900_000);
  void store;
});

test('long-poll: an idle poll takes no write lock, and an enqueue in the same process wakes it at once', async () => {
  const { service, db } = testService();
  service.putQueue('wake', {}, 'admin');
  /** @type {string[]} */ const sql = [];
  const raw = db.raw;
  const exec = raw.exec.bind(raw);
  raw.exec = (/** @type {string} */ q) => { sql.push(q); return exec(q); };
  const t0 = Date.now();
  const waiting = service.pull('wake', { waitSec: 5 }, undefined);
  await new Promise((r) => setTimeout(r, 450));
  assert.equal(sql.filter((q) => /BEGIN/i.test(q)).length, 0, 'no write transaction while the queue is empty');
  service.enqueue('wake', [{ body: 'x' }], 'app');
  const got = await waiting;
  assert.equal(got.length, 1);
  assert.ok(Date.now() - t0 < 1500, 'delivered right after the enqueue, not after the full wait');
});

test('events: dead letters are announced once per queue and run, the backlog at start is not news, retention reports removals', async () => {
  const clock = manualClock();
  /** @type {[string, any][]} */ const out = [];
  const publisher = { publish: (/** @type {string} */ t, /** @type {any} */ d) => { out.push([t, d]); return true; } };
  const { service } = testService({ DEAD_RETENTION_DAYS: '1' }, clock.now, publisher);
  service.putQueue('jobs', { maxAttempts: 1 }, 'x');
  service.putQueue('mail', { maxAttempts: 1 }, 'x');
  service.maintain();
  assert.deepEqual(out, [], 'the first run only sets the baseline');
  const kill = async (/** @type {string} */ q) => {
    service.enqueue(q, [{ body: 1 }], 'app');
    const [m] = await service.pull(q, {});
    service.nack(q, m.id, /** @type {string} */ (m.lease_token), {});
  };
  await kill('jobs'); await kill('jobs'); await kill('mail');
  service.maintain();
  assert.deepEqual(out.map((/** @type {[string, any]} */ [t, d]) => `${t}:${d.queue}:${d.count}:${d.dead}`).sort(), ['ops.queue.dead_letter:jobs:2:2', 'ops.queue.dead_letter:mail:1:1']);
  out.length = 0;
  service.maintain();
  assert.deepEqual(out, [], 'nothing new, nothing announced');
  clock.advance(2 * 86_400_000);
  service.maintain();
  assert.deepEqual(out, [['ops.queue.dead_expired', { removed: 3, retentionDays: 1 }]]);
});

test('dead-letter queues: a ring of any length is refused, a chain is not', () => {
  const { service } = testService();
  for (const name of ['a', 'b', 'c', 'd']) service.putQueue(name, {}, 'x');
  service.putQueue('a', { deadLetterQueue: 'b' }, 'x');
  service.putQueue('b', { deadLetterQueue: 'c' }, 'x');
  assert.throws(() => service.putQueue('c', { deadLetterQueue: 'a' }, 'x'), fails('INVALID_ARGUMENT'));
  assert.throws(() => service.putQueue('b', { deadLetterQueue: 'a' }, 'x'), fails('INVALID_ARGUMENT'));
  service.putQueue('c', { deadLetterQueue: 'd' }, 'x');
  // A ring stored by an earlier version does not hang the check for a queue that leads into it.
  service.store.upsertQueue({ ...service.queue('d'), dead_letter_queue: 'b' });
  assert.equal(service.putQueue('a', { deadLetterQueue: 'b' }, 'x').queue.dead_letter_queue, 'b');
});

test('TTL: a message that expires while the dead-letter queue is full stays dead in place, its dedupe key free, and can be redriven', async () => {
  const clock = manualClock();
  const { service } = testService({}, clock.now);
  service.putQueue('dlq', { maxDepth: 1 }, 'x');
  service.putQueue('work', { deadLetterQueue: 'dlq' }, 'x');
  service.enqueue('dlq', [{ body: 'there before' }], 'x');
  const [{ message }] = service.enqueue('work', [{ body: 'w', ttlSec: 5, dedupeKey: 'k' }], 'x');
  clock.advance(6_000);
  const [next] = service.enqueue('work', [{ body: 'new', dedupeKey: 'k' }], 'x');
  assert.equal(next.deduplicated, false, 'the expired holder of the key does not swallow the new message');
  const kept = service.message('work', message.id);
  assert.deepEqual([kept.state, kept.last_error, kept.dedupe_key], ['dead', 'expired', null]);
  assert.deepEqual(service.redrive('work', [message.id]), { redriven: 1, skipped: 0 });
  assert.equal(service.message('work', message.id).state, 'ready');
});

test('a full queue answers the repeat of a held dedupe key and counts only new messages of a batch', () => {
  const { service } = testService();
  service.putQueue('jobs', { maxDepth: 2 }, 'x');
  const [first] = service.enqueue('jobs', [{ body: 1, dedupeKey: 'one' }, { body: 2, dedupeKey: 'two' }], 'x');
  const [again] = service.enqueue('jobs', [{ body: 1, dedupeKey: 'one' }], 'x');
  assert.deepEqual([again.deduplicated, again.message.id], [true, first.message.id]);
  assert.throws(() => service.enqueue('jobs', [{ body: 1, dedupeKey: 'one' }, { body: 3 }], 'x'), fails('QUEUE_FULL'));
  assert.equal(service.store.depth('jobs'), 2, 'a refused batch leaves nothing behind');
});

test('redrive back fills the origin queue up to its limit and skips the rest', () => {
  const { service } = testService();
  service.putQueue('dlq', {}, 'x');
  service.putQueue('o', { deadLetterQueue: 'dlq', maxDepth: 2, defaultTtlSec: 1 }, 'x');
  for (let round = 0; round < 2; round++) {
    service.enqueue('o', [{ body: 1 }, { body: 2 }], 'x');
    service.sweepExpired(service.now() + 2_000);
  }
  assert.equal(service.store.depth('dlq'), 4);
  assert.deepEqual(service.redrive('dlq', null, { back: true }), { redriven: 2, skipped: 2 });
  assert.deepEqual([service.store.depth('o'), service.store.depth('dlq')], [2, 2]);
});
