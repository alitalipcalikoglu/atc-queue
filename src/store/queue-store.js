import { randomUUID } from 'node:crypto';
import { Ids } from '@atc-web/atc-service-core/ids';

/** @typedef {import('../db.js').Database} Database */
/** @typedef {import('../types.js').QueueRow} QueueRow */
/** @typedef {import('../types.js').MessageRow} MessageRow */

/**
 * Queues, messages and counters. Claims run in one `BEGIN IMMEDIATE` transaction so two pullers
 * never get the same message; every lease-holder write is fenced on the lease token.
 */
export class QueueStore {
  static Q = 'name, description, visibility_sec, max_attempts, backoff_base_sec, backoff_max_sec, paused, created_by, created_at, updated_at, push_url, push_secret, push_concurrency, default_ttl_sec, dead_letter_queue, max_depth, push_retry, push_timeout_ms';
  static M = 'seq, id, queue, body, priority, dedupe_key, state, attempts, available_at, lease_token, lease_until, last_error, enqueued_by, enqueued_at, dead_at, expires_at, meta';
  /** Rows a sweep handles per run, so one maintenance tick stays short. */
  static SWEEP_LIMIT = 1_000;

  /** @param {Database} db */
  constructor(db) {
    this.db = db;
    const { Q, M } = QueueStore;
    const fenced = "WHERE queue = ? AND id = ? AND lease_token = ? AND state = 'leased'";
    this.stmt = {
      upsertQueue: db.prepare(`INSERT INTO queues (${Q}) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(name) DO UPDATE SET description = excluded.description, visibility_sec = excluded.visibility_sec, max_attempts = excluded.max_attempts, backoff_base_sec = excluded.backoff_base_sec, backoff_max_sec = excluded.backoff_max_sec, paused = excluded.paused, updated_at = excluded.updated_at,
          push_url = excluded.push_url, push_secret = excluded.push_secret, push_concurrency = excluded.push_concurrency,
          default_ttl_sec = excluded.default_ttl_sec, dead_letter_queue = excluded.dead_letter_queue, max_depth = excluded.max_depth, push_retry = excluded.push_retry, push_timeout_ms = excluded.push_timeout_ms`),
      clearDlqRefs: db.prepare('UPDATE queues SET dead_letter_queue = NULL WHERE dead_letter_queue = ?'),
      dlqUsers: db.prepare('SELECT name FROM queues WHERE dead_letter_queue = ? ORDER BY name'),
      pushQueues: db.prepare(`SELECT ${Q} FROM queues WHERE push_url IS NOT NULL AND paused = 0 ORDER BY name`),
      queue: db.prepare(`SELECT ${Q} FROM queues WHERE name = ?`),
      queues: db.prepare(`SELECT ${Q} FROM queues ORDER BY name`),
      queueCount: db.prepare('SELECT COUNT(*) AS n FROM queues'),
      deleteQueue: db.prepare('DELETE FROM queues WHERE name = ?'),
      insert: db.prepare(`INSERT INTO messages (id, queue, body, priority, dedupe_key, state, attempts, available_at, enqueued_by, enqueued_at, expires_at) VALUES (?, ?, ?, ?, ?, 'ready', 0, ?, ?, ?, ?)`),
      byDedupe: db.prepare(`SELECT ${M} FROM messages WHERE queue = ? AND dedupe_key = ?`),
      get: db.prepare(`SELECT ${M} FROM messages WHERE queue = ? AND id = ?`),
      depth: db.prepare('SELECT COALESCE(SUM(n), 0) AS n FROM message_counts WHERE queue = ?'),
      counts: db.prepare('SELECT queue, state, n FROM message_counts'),
      // A message past its TTL is never handed out, even when the sweep has not removed it yet.
      hasDue: db.prepare(`SELECT 1 AS x FROM messages INDEXED BY messages_due WHERE queue = ?1 AND state = 'ready' AND available_at <= ?2 AND (expires_at IS NULL OR expires_at > ?2) LIMIT 1`),
      due: db.prepare(`SELECT ${M} FROM messages WHERE queue = ?1 AND state = 'ready' AND available_at <= ?2 AND (expires_at IS NULL OR expires_at > ?2) ORDER BY priority DESC, available_at, seq LIMIT ?3`),
      lease: db.prepare("UPDATE messages SET state = 'leased', attempts = attempts + 1, lease_token = ?, lease_until = ? WHERE seq = ? AND state = 'ready'"),
      ack: db.prepare(`DELETE FROM messages ${fenced}`),
      extend: db.prepare(`UPDATE messages SET lease_until = ? ${fenced}`),
      retry: db.prepare(`UPDATE messages SET state = 'ready', available_at = ?, lease_token = NULL, lease_until = NULL, last_error = ? ${fenced}`),
      bury: db.prepare(`UPDATE messages SET state = 'dead', dead_at = ?, lease_token = NULL, lease_until = NULL, last_error = ? ${fenced}`),
      expiredLeases: db.prepare(`SELECT ${M} FROM messages WHERE state = 'leased' AND lease_until < ? ORDER BY lease_until LIMIT ?`),
      expireRetry: db.prepare("UPDATE messages SET state = 'ready', available_at = ?, lease_token = NULL, lease_until = NULL, last_error = 'lease expired' WHERE seq = ? AND state = 'leased'"),
      expireBury: db.prepare("UPDATE messages SET state = 'dead', dead_at = ?, lease_token = NULL, lease_until = NULL, last_error = 'lease expired' WHERE seq = ? AND state = 'leased'"),
      // Expired with a full dead-letter queue. The dedupe key is freed, as for every expired message.
      ttlBury: db.prepare("UPDATE messages SET state = 'dead', dead_at = ?, dedupe_key = NULL, last_error = 'expired' WHERE seq = ? AND state = 'ready'"),
      // TTL sweep: ready (due or delayed) messages past their expiry. Leased ones are left to their consumer.
      expiredMessages: db.prepare(`SELECT ${M} FROM messages WHERE state = 'ready' AND expires_at IS NOT NULL AND expires_at <= ? ORDER BY expires_at LIMIT ?`),
      deleteSeq: db.prepare('DELETE FROM messages WHERE seq = ?'),
      // Move into a dead-letter queue: same id, attempts reset, dedupe key and TTL dropped (they belonged to the origin queue).
      moveToDlq: db.prepare("UPDATE messages SET queue = ?, state = 'ready', attempts = 0, available_at = ?, lease_token = NULL, lease_until = NULL, dead_at = NULL, dedupe_key = NULL, expires_at = NULL, meta = ? WHERE seq = ?"),
      originCandidates: db.prepare(`SELECT ${M} FROM messages WHERE queue = ? AND state = 'ready' AND meta IS NOT NULL AND json_extract(meta, '$.origin') IS NOT NULL ORDER BY seq`),
      moveBack: db.prepare("UPDATE messages SET queue = ?, state = 'ready', attempts = 0, available_at = ?, last_error = NULL, meta = ? WHERE seq = ? AND state = 'ready'"),
      // The TTL is dropped: with a passed one still set, the next sweep would remove what was just sent back to work.
      redriveOne: db.prepare("UPDATE messages SET state = 'ready', attempts = 0, available_at = ?, dead_at = NULL, last_error = NULL, expires_at = NULL WHERE queue = ? AND id = ? AND state = 'dead'"),
      redriveAll: db.prepare("UPDATE messages SET state = 'ready', attempts = 0, available_at = ?, dead_at = NULL, last_error = NULL, expires_at = NULL WHERE queue = ? AND state = 'dead'"),
      deleteMessage: db.prepare("DELETE FROM messages WHERE queue = ? AND id = ? AND state <> 'leased'"),
      purgeState: db.prepare('DELETE FROM messages WHERE queue = ? AND state = ?'),
      purgeAll: db.prepare('DELETE FROM messages WHERE queue = ?'),
      purgeDead: db.prepare("DELETE FROM messages INDEXED BY messages_dead WHERE state = 'dead' AND dead_at < ?"),
      bump: db.prepare('INSERT INTO counters (queue, name, value) VALUES (?, ?, ?) ON CONFLICT(queue, name) DO UPDATE SET value = value + excluded.value'),
      counters: db.prepare('SELECT name, value FROM counters WHERE queue = ?'),
      allCounters: db.prepare('SELECT queue, name, value FROM counters'),
      delayed: db.prepare("SELECT COUNT(*) AS n FROM messages INDEXED BY messages_due WHERE queue = ? AND state = 'ready' AND available_at > ?"),
      oldestReady: db.prepare("SELECT MIN(available_at) AS t FROM messages INDEXED BY messages_due WHERE queue = ? AND state = 'ready' AND available_at <= ?"),
    };
  }

  /** Time-ordered, unique message id. */
  static newId() {
    return Ids.create('msg');
  }

  /** @param {QueueRow} q */
  upsertQueue(q) {
    this.stmt.upsertQueue.run(q.name, q.description, q.visibility_sec, q.max_attempts, q.backoff_base_sec, q.backoff_max_sec, q.paused, q.created_by, q.created_at, q.updated_at, q.push_url, q.push_secret, q.push_concurrency, q.default_ttl_sec, q.dead_letter_queue, q.max_depth, q.push_retry, q.push_timeout_ms);
  }

  /** Queues that dead-letter into `name`. @param {string} name */
  dlqUsers(name) { return /** @type {{ name: string }[]} */ (this.stmt.dlqUsers.all(name)).map((r) => r.name); }
  /** A deleted dead-letter queue leaves its users dead-lettering in place again. @param {string} name */
  clearDlqRefs(name) { return Number(this.stmt.clearDlqRefs.run(name).changes); }

  /** Unpaused queues in push mode. @returns {QueueRow[]} */
  pushQueues() { return /** @type {QueueRow[]} */ (this.stmt.pushQueues.all()); }

  /** @param {string} name @returns {QueueRow|undefined} */
  queue(name) { return /** @type {QueueRow|undefined} */ (this.stmt.queue.get(name)); }
  /** @returns {QueueRow[]} */
  queues() { return /** @type {QueueRow[]} */ (this.stmt.queues.all()); }
  queueCount() { return Number(/** @type {{ n: number }} */ (this.stmt.queueCount.get()).n); }
  /** @param {string} name */
  deleteQueue(name) { return Number(this.stmt.deleteQueue.run(name).changes) === 1; }
  /** Messages in the queue, every state. @param {string} queue */
  depth(queue) { return Number(/** @type {{ n: number }} */ (this.stmt.depth.get(queue)).n); }

  /**
   * A dedupe key already in the queue answers that message; the caller removes one past its TTL first (see `expiredDuplicate`).
   * @param {{ queue: string, body: string, priority: number, dedupeKey: string|null, availableAt: number, expiresAt: number|null, by: string }} m
   * @param {number} now
   * @returns {{ row: MessageRow, deduplicated: boolean }}
   */
  insert(m, now) {
    if (m.dedupeKey) {
      const existing = /** @type {MessageRow|undefined} */ (this.stmt.byDedupe.get(m.queue, m.dedupeKey));
      if (existing) return { row: existing, deduplicated: true };
    }
    const id = QueueStore.newId();
    this.stmt.insert.run(id, m.queue, m.body, m.priority, m.dedupeKey, m.availableAt, m.by, now, m.expiresAt);
    this.bump(m.queue, 'enqueued', 1);
    return { row: /** @type {MessageRow} */ (this.get(m.queue, id)), deduplicated: false };
  }

  /** @param {string} queue @param {string} id @returns {MessageRow|undefined} */
  get(queue, id) { return /** @type {MessageRow|undefined} */ (this.stmt.get.get(queue, id)); }

  /** The message holding this dedupe key, when its TTL has passed and only the sweep is still to come. @param {string} queue @param {string} key @param {number} now @returns {MessageRow|undefined} */
  expiredDuplicate(queue, key, now) {
    const m = /** @type {MessageRow|undefined} */ (this.stmt.byDedupe.get(queue, key));
    return m && m.state === 'ready' && m.expires_at !== null && m.expires_at <= now ? m : undefined;
  }

  /** @param {string} queue @param {string} key */
  holdsKey(queue, key) { return this.stmt.byDedupe.get(queue, key) !== undefined; }

  /** Read-only peek: is anything ready to lease? Takes no write lock, so idle long-polls stay cheap. @param {string} queue @param {number} now */
  hasDue(queue, now) { return this.stmt.hasDue.get(queue, now) !== undefined; }

  /**
   * Lease up to `limit` due messages. Must run inside a transaction.
   * @param {string} queue @param {number} now @param {number} limit @param {number} leaseMs
   * @returns {MessageRow[]}
   */
  claim(queue, now, limit, leaseMs) {
    /** @type {MessageRow[]} */
    const out = [];
    for (const m of /** @type {MessageRow[]} */ (this.stmt.due.all(queue, now, limit))) {
      const token = randomUUID();
      if (Number(this.stmt.lease.run(token, now + leaseMs, m.seq).changes) === 1) out.push({ ...m, state: 'leased', attempts: m.attempts + 1, lease_token: token, lease_until: now + leaseMs });
    }
    return out;
  }

  /** @param {string} queue @param {string} id @param {string} token */
  ack(queue, id, token) { return Number(this.stmt.ack.run(queue, id, token).changes) === 1; }
  /** @param {string} queue @param {string} id @param {string} token @param {number} until */
  extend(queue, id, token, until) { return Number(this.stmt.extend.run(until, queue, id, token).changes) === 1; }
  /** @param {string} queue @param {string} id @param {string} token @param {number} at @param {string|null} error */
  retry(queue, id, token, at, error) { return Number(this.stmt.retry.run(at, error, queue, id, token).changes) === 1; }
  /** @param {string} queue @param {string} id @param {string} token @param {number} now @param {string|null} error */
  bury(queue, id, token, now, error) { return Number(this.stmt.bury.run(now, error, queue, id, token).changes) === 1; }

  /** Leased messages whose lease ran out, oldest first. @param {number} now @returns {MessageRow[]} */
  expiredLeases(now) { return /** @type {MessageRow[]} */ (this.stmt.expiredLeases.all(now, QueueStore.SWEEP_LIMIT)); }
  /** Ready messages past their TTL, soonest first. @param {number} now @returns {MessageRow[]} */
  expiredMessages(now) { return /** @type {MessageRow[]} */ (this.stmt.expiredMessages.all(now, QueueStore.SWEEP_LIMIT)); }
  /** A lease that ran out, back to ready at `at`. @param {number} seq @param {number} at */
  expireRetry(seq, at) { return Number(this.stmt.expireRetry.run(at, seq).changes) === 1; }
  /** A lease that ran out on the last attempt: dead in place. @param {number} seq @param {number} now */
  ttlBury(seq, now) { return Number(this.stmt.ttlBury.run(now, seq).changes) === 1; }
  /** @param {number} seq @param {number} now */
  expireBury(seq, now) { return Number(this.stmt.expireBury.run(now, seq).changes) === 1; }
  /** @param {number} seq */
  deleteSeq(seq) { return Number(this.stmt.deleteSeq.run(seq).changes) === 1; }

  /**
   * Move a message into a dead-letter queue, keeping its id and body; `meta.origin` says where it
   * came from and why.
   * @param {MessageRow} m @param {string} dlq @param {import('../types.js').MessageOrigin} origin @param {number} now
   */
  moveToDlq(m, dlq, origin, now) {
    const meta = /** @type {import('../types.js').MessageMeta} */ (m.meta ? JSON.parse(m.meta) : {});
    this.stmt.moveToDlq.run(dlq, now, JSON.stringify({ ...meta, origin }), m.seq);
    this.bump(dlq, 'dead_lettered', 1);
  }

  /** Ready messages of a dead-letter queue that remember their origin. @param {string} dlq @returns {MessageRow[]} */
  originCandidates(dlq) { return /** @type {MessageRow[]} */ (this.stmt.originCandidates.all(dlq)); }

  /**
   * Send a dead-lettered message back to its origin queue: attempts reset, `meta.origin` becomes
   * `meta.redrivenFrom`.
   * @param {MessageRow} m @param {string} origin @param {number} now
   */
  moveBack(m, origin, now) {
    const { origin: _o, ...rest } = /** @type {import('../types.js').MessageMeta} */ (JSON.parse(/** @type {string} */ (m.meta)));
    return Number(this.stmt.moveBack.run(origin, now, JSON.stringify({ ...rest, redrivenFrom: m.queue }), m.seq).changes) === 1;
  }

  /** Dead letters per queue, every queue listed. @returns {Map<string, number>} */
  deadCounts() {
    const out = new Map(this.queues().map((q) => [q.name, 0]));
    for (const r of this.#counts()) if (r.state === 'dead') out.set(r.queue, Number(r.n));
    return out;
  }

  /** @returns {{ queue: string, state: 'ready'|'leased'|'dead', n: number }[]} */
  #counts() { return /** @type {any} */ (this.stmt.counts.all()); }

  /** Exponential backoff after `attempts` deliveries. @param {number} attempts @param {number} baseSec @param {number} maxSec */
  static backoffMs(attempts, baseSec, maxSec) {
    return Math.min(maxSec, baseSec * 2 ** Math.max(0, attempts - 1)) * 1000;
  }

  /** @param {string} queue @param {string[]|null} ids null = every dead letter @param {number} now */
  redrive(queue, ids, now) {
    const n = ids === null ? Number(this.stmt.redriveAll.run(now, queue).changes) : ids.reduce((a, id) => a + Number(this.stmt.redriveOne.run(now, queue, id).changes), 0);
    if (n) this.bump(queue, 'redriven', n);
    return n;
  }

  /** @param {string} queue @param {string} id */
  deleteMessage(queue, id) { return Number(this.stmt.deleteMessage.run(queue, id).changes) === 1; }

  /** @param {string} queue @param {'ready'|'dead'|'all'} which */
  purge(queue, which) {
    return Number((which === 'all' ? this.stmt.purgeAll.run(queue) : this.stmt.purgeState.run(queue, which)).changes);
  }

  /** @param {number} before */
  purgeDead(before) { return Number(this.stmt.purgeDead.run(before).changes); }

  /**
   * Browse one queue by state, oldest first; `delayed` = ready but not yet due.
   * @param {string} queue
   * @param {{ state?: 'ready'|'delayed'|'leased'|'dead', after?: number, limit: number }} q
   * @param {number} now
   * @returns {MessageRow[]}
   */
  list(queue, { state, after = 0, limit }, now) {
    const where = ['queue = ?', 'seq > ?'];
    /** @type {(string|number)[]} */
    const args = [queue, after];
    if (state === 'delayed') { where.push("state = 'ready' AND available_at > ?"); args.push(now); }
    else if (state === 'ready') { where.push("state = 'ready' AND available_at <= ?"); args.push(now); }
    else if (state) { where.push('state = ?'); args.push(state); }
    args.push(limit);
    return /** @type {MessageRow[]} */ (this.db.prepare(`SELECT ${QueueStore.M} FROM messages WHERE ${where.join(' AND ')} ORDER BY seq LIMIT ?`).all(...args));
  }

  /** @param {string} queue @param {string} name @param {number} by */
  bump(queue, name, by) { this.stmt.bump.run(queue, name, by); }

  /** @param {string} queue @returns {Record<string, number>} */
  counters(queue) {
    return Object.fromEntries(/** @type {{ name: string, value: number }[]} */ (this.stmt.counters.all(queue)).map((c) => [c.name, Number(c.value)]));
  }

  /**
   * Depth by state per queue, counters and the age of the oldest due message.
   * @param {number} now
   * @returns {Map<string, { ready: number, delayed: number, leased: number, dead: number, oldestReadyMs: number|null, counters: Record<string, number> }>}
   */
  summary(now) {
    /** @type {Map<string, { ready: number, delayed: number, leased: number, dead: number, oldestReadyMs: number|null, counters: Record<string, number> }>} */
    const out = new Map(this.queues().map((q) => [q.name, { ready: 0, delayed: 0, leased: 0, dead: 0, oldestReadyMs: null, counters: {} }]));
    for (const r of this.#counts()) {
      const q = out.get(r.queue);
      if (!q) continue;
      q[r.state] = Number(r.n);
      if (r.state !== 'ready' || q.ready === 0) continue;
      q.delayed = Number(/** @type {{ n: number }} */ (this.stmt.delayed.get(r.queue, now)).n);
      q.ready -= q.delayed;
      const oldest = /** @type {{ t: number|null }} */ (this.stmt.oldestReady.get(r.queue, now)).t;
      if (oldest !== null) q.oldestReadyMs = now - Number(oldest);
    }
    for (const r of /** @type {{ queue: string, name: string, value: number }[]} */ (this.stmt.allCounters.all())) { const q = out.get(r.queue); if (q) q.counters[r.name] = Number(r.value); }
    return out;
  }
}
