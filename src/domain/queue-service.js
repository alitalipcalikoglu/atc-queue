import { EventEmitter } from 'node:events';
import { EventPublisher } from '@atc-web/atc-service-core/events';
import { QueueError } from './errors.js';
import { QueueStore } from '../store/queue-store.js';

/** @typedef {import('../types.js').QueueRow} QueueRow */
/** @typedef {import('../types.js').MessageRow} MessageRow */
/** @typedef {import('../types.js').PushRetry} PushRetry */
/** @typedef {import('../types.js').MessageOrigin} MessageOrigin */

/** The retry rules a nack or an expired lease follows. @typedef {{ maxAttempts: number, backoffBaseSec: number, backoffMaxSec: number }} RetryRules */

/**
 * Queue semantics: at-least-once delivery with visibility leases. A pulled message is invisible
 * until its lease ends; `ack` deletes it, `nack` (or an expired lease) makes it visible again after
 * a backoff, and after `max_attempts` deliveries it becomes a dead letter that stays until redriven,
 * deleted, purged or expired.
 */
export class QueueService {
  static NAME = /^[a-z][a-z0-9._-]{0,63}$/;
  static DEFAULTS = { visibilitySec: 30, maxAttempts: 5, backoffBaseSec: 5, backoffMaxSec: 900 };
  static POLL_MS = 200;
  /** Receipts per batch ack or nack. */
  static MAX_RECEIPTS = 100;

  /**
   * @param {object} deps
   * @param {import('../db.js').Database} deps.db
   * @param {QueueStore} deps.store
   * @param {import('../types.js').Limits} deps.limits
   * @param {import('@atc-web/atc-service-core/events').EventPublisher} [deps.publisher]
   * @param {{ guard: import('@atc-web/atc-service-core/http').NetGuard, box: import('@atc-web/atc-service-core/secrets').SecretBox }|null} [deps.push]  Push delivery; null = off.
   * @param {() => number} [deps.now]
   */
  constructor({ db, store, limits, publisher = new EventPublisher({ source: 'atc-queue', target: null }), push = null, now = Date.now }) {
    this.push = push;
    this.db = db;
    this.store = store;
    this.limits = limits;
    this.publisher = publisher;
    /** Dead-letter count per queue at the last maintenance; null until the first run (the backlog at start is not news). @type {Map<string, number>|null} */
    this.deadSeen = null;
    this.now = now;
    /** Wakes long-polls on shutdown. */
    this.stopping = new AbortController();
    /** Emits the queue name when messages arrive, so a long-poll in this process does not wait out its poll interval. */
    this.wake = new EventEmitter().setMaxListeners(0);
    /** Emits `queue` with the queue name after the commit that made messages due there (push delivery listens). */
    this.enqueued = new EventEmitter();
    /** Messages moved into a dead-letter queue since the last maintenance run, per origin queue (for `ops.queue.dead_letter`). @type {Map<string, number>} */
    this.dlqMoved = new Map();
    /** What the open transaction does once it is committed. @type {(() => void)[]} */
    this.afterCommit = [];
    /** Largest `push.timeoutMs` a queue may set; set by the composition root from `PUSH_MAX_TIMEOUT_MS`. */
    this.pushMaxTimeoutMs = 120_000;
  }

  /**
   * A transaction whose announcements ({@link #arrived}, `dlqMoved`) wait for the commit: a listener
   * opens transactions of its own (the pusher leases what arrived), and nobody may hear of a message
   * that is rolled back.
   * @template T @param {() => T} fn @returns {T}
   */
  #commit(fn) {
    /** @type {T} */
    let out;
    try {
      out = this.db.transaction(fn);
    } catch (err) {
      this.afterCommit = [];
      throw err;
    }
    const effects = this.afterCommit;
    this.afterCommit = [];
    for (const effect of effects) effect();
    return out;
  }

  /** Messages became due in `queue`: wake its long-polls and the pusher, after the commit. @param {string} queue */
  #arrived(queue) {
    this.afterCommit.push(() => { this.wake.emit(queue); this.enqueued.emit('queue', queue); });
  }

  /** @param {string} name @returns {QueueRow} */
  queue(name) {
    const q = this.store.queue(name);
    if (!q) throw new QueueError('QUEUE_NOT_FOUND', `queue "${name}" does not exist`);
    return q;
  }

  /**
   * Create or update a queue's settings; omitted fields keep their value (or the default).
   * @param {string} name
   * @param {{ description?: string, visibilitySec?: number, maxAttempts?: number, backoffBaseSec?: number, backoffMaxSec?: number, paused?: boolean, defaultTtlSec?: number, deadLetterQueue?: string|null, maxDepth?: number, push?: { url: string, secret?: string, concurrency?: number, retry?: Partial<PushRetry>|null, timeoutMs?: number|null }|null }} input
   * @param {string} actor
   * @returns {{ queue: QueueRow, created: boolean }}
   */
  putQueue(name, input, actor) {
    if (!QueueService.NAME.test(name)) throw new QueueError('INVALID_ARGUMENT', 'queue name must match [a-z][a-z0-9._-]{0,63}');
    return this.db.transaction(() => {
      const cur = this.store.queue(name);
      if (!cur && this.store.queueCount() >= this.limits.maxQueues) throw new QueueError('LIMIT_EXCEEDED', `at most ${this.limits.maxQueues} queues`);
      const d = QueueService.DEFAULTS;
      const now = this.now();
      const row = {
        name,
        description: input.description ?? cur?.description ?? '',
        visibility_sec: input.visibilitySec ?? cur?.visibility_sec ?? d.visibilitySec,
        max_attempts: input.maxAttempts ?? cur?.max_attempts ?? d.maxAttempts,
        backoff_base_sec: input.backoffBaseSec ?? cur?.backoff_base_sec ?? d.backoffBaseSec,
        backoff_max_sec: input.backoffMaxSec ?? cur?.backoff_max_sec ?? d.backoffMaxSec,
        paused: input.paused === undefined ? (cur?.paused ?? 0) : input.paused ? 1 : 0,
        created_by: cur?.created_by ?? actor, created_at: cur?.created_at ?? now, updated_at: now,
        default_ttl_sec: input.defaultTtlSec ?? cur?.default_ttl_sec ?? 0,
        dead_letter_queue: input.deadLetterQueue === undefined ? (cur?.dead_letter_queue ?? null) : input.deadLetterQueue,
        max_depth: input.maxDepth ?? cur?.max_depth ?? 0,
        ...this.#pushSettings(input.push, cur),
      };
      if (row.backoff_max_sec < row.backoff_base_sec) throw new QueueError('INVALID_ARGUMENT', 'backoffMaxSec must be >= backoffBaseSec');
      if (row.dead_letter_queue !== null) {
        if (row.dead_letter_queue === name) throw new QueueError('INVALID_ARGUMENT', 'deadLetterQueue must be another queue');
        const dlq = this.store.queue(row.dead_letter_queue);
        if (!dlq) throw new QueueError('INVALID_ARGUMENT', `deadLetterQueue "${row.dead_letter_queue}" does not exist; create it first`);
        // Around a ring a message that always fails would travel for good: every move resets its attempts.
        const chain = [dlq.name];
        for (let next = dlq.dead_letter_queue; next && !chain.includes(next); next = this.store.queue(next)?.dead_letter_queue ?? null) {
          chain.push(next);
          if (next === name) throw new QueueError('INVALID_ARGUMENT', `"${dlq.name}" already dead-letters into "${name}" (${chain.join(' > ')}); dead-letter queues cannot form a ring`);
        }
      }
      this.store.upsertQueue(row);
      return { queue: this.queue(name), created: !cur };
    });
  }

  /**
   * Push columns for a queue: `undefined` keeps the current ones, `null` switches back to pull mode.
   * @param {{ url: string, secret?: string, concurrency?: number, retry?: Partial<PushRetry>|null, timeoutMs?: number|null }|null|undefined} push @param {QueueRow|undefined} cur
   */
  #pushSettings(push, cur) {
    if (push === undefined) return { push_url: cur?.push_url ?? null, push_secret: cur?.push_secret ?? null, push_concurrency: cur?.push_concurrency ?? 1, push_retry: cur?.push_retry ?? null, push_timeout_ms: cur?.push_timeout_ms ?? null };
    if (push === null) return { push_url: null, push_secret: null, push_concurrency: 1, push_retry: null, push_timeout_ms: null };
    if (!this.push) throw new QueueError('PUSH_DISABLED', 'push delivery is off on this server (PUSH_SECRETS_KEY is not set)');
    try {
      this.push.guard.check(push.url);
    } catch (err) {
      throw new QueueError('INVALID_PUSH_URL', err instanceof Error ? err.message : String(err));
    }
    const sealed = push.secret !== undefined ? this.push.box.seal(push.secret) : cur?.push_secret;
    if (!sealed) throw new QueueError('INVALID_ARGUMENT', 'push.secret is required when push is first configured');
    /** @type {string|null} */
    let retry = cur?.push_retry ?? null;
    if (push.retry === null) retry = null;
    else if (push.retry !== undefined) {
      const r = { backoffBaseSec: 5, backoffCapSec: 900, ...push.retry };
      if (r.maxAttempts === undefined) throw new QueueError('INVALID_ARGUMENT', 'push.retry.maxAttempts is required');
      if (r.backoffCapSec < r.backoffBaseSec) throw new QueueError('INVALID_ARGUMENT', 'push.retry.backoffCapSec must be >= push.retry.backoffBaseSec');
      retry = JSON.stringify({ maxAttempts: r.maxAttempts, backoffBaseSec: r.backoffBaseSec, backoffCapSec: r.backoffCapSec });
    }
    /** @type {number|null} */
    let timeoutMs = cur?.push_timeout_ms ?? null;
    if (push.timeoutMs === null) timeoutMs = null;
    else if (push.timeoutMs !== undefined) {
      if (push.timeoutMs > this.pushMaxTimeoutMs) throw new QueueError('INVALID_ARGUMENT', `push.timeoutMs must be <= PUSH_MAX_TIMEOUT_MS (${this.pushMaxTimeoutMs})`);
      timeoutMs = push.timeoutMs;
    }
    return { push_url: push.url, push_secret: sealed, push_concurrency: push.concurrency ?? cur?.push_concurrency ?? 1, push_retry: retry, push_timeout_ms: timeoutMs };
  }

  /**
   * The retry rules for a message of this queue: a push queue's own `push.retry` when set, else the
   * queue's pull settings.
   * @param {QueueRow} q @returns {RetryRules}
   */
  static rules(q) {
    if (q.push_url && q.push_retry) {
      const r = /** @type {PushRetry} */ (JSON.parse(q.push_retry));
      return { maxAttempts: r.maxAttempts, backoffBaseSec: r.backoffBaseSec, backoffMaxSec: r.backoffCapSec };
    }
    return { maxAttempts: Number(q.max_attempts), backoffBaseSec: Number(q.backoff_base_sec), backoffMaxSec: Number(q.backoff_max_sec) };
  }

  /** A push queue's per-delivery timeout: its own, else the server default. @param {QueueRow} q @param {number} serverTimeoutMs */
  static pushTimeoutMs(q, serverTimeoutMs) {
    return q.push_timeout_ms === null || q.push_timeout_ms === undefined ? serverTimeoutMs : Number(q.push_timeout_ms);
  }

  /** Refuses a queue that still holds messages unless `force`. @param {string} name @param {boolean} force */
  deleteQueue(name, force) {
    this.db.transaction(() => {
      this.queue(name);
      const depth = this.store.depth(name);
      if (depth && !force) throw new QueueError('QUEUE_NOT_EMPTY', `queue "${name}" holds ${depth} messages; purge it or pass force=true`, { depth });
      const users = this.store.dlqUsers(name);
      if (users.length && !force) throw new QueueError('QUEUE_NOT_EMPTY', `queue "${name}" is the dead-letter queue of ${users.join(', ')}; pass force=true to detach them`, { users });
      this.store.clearDlqRefs(name);
      this.store.deleteQueue(name);
    });
  }

  /**
   * @param {string} queue
   * @param {{ body: unknown, delaySec?: number, priority?: number, dedupeKey?: string, ttlSec?: number }[]} items
   * @param {string} actor
   * @returns {{ message: MessageRow, deduplicated: boolean }[]}
   */
  enqueue(queue, items, actor) {
    // The platform's one code for an oversize batch: 413 BATCH_TOO_LARGE (the schema only caps the absolute maximum).
    if (items.length > this.limits.maxBatch) throw new QueueError('BATCH_TOO_LARGE', `at most ${this.limits.maxBatch} messages per request`);
    const encoded = items.map((m) => {
      const body = JSON.stringify(m.body ?? null);
      if (Buffer.byteLength(body) > this.limits.maxMessageBytes) throw new QueueError('MESSAGE_TOO_LARGE', `message body exceeds MAX_MESSAGE_BYTES (${this.limits.maxMessageBytes})`);
      return { ...m, body };
    });
    return this.#commit(() => {
      const q = this.queue(queue);
      const depth = this.store.depth(queue);
      const now = this.now();
      this.#arrived(queue);
      return encoded.map((m) => {
        const delaySec = m.delaySec ?? 0;
        const ttlSec = m.ttlSec ?? Number(q.default_ttl_sec);
        if (ttlSec > 0 && ttlSec <= delaySec) throw new QueueError('INVALID_ARGUMENT', `ttlSec (${ttlSec}) must be greater than delaySec (${delaySec}); the message would expire before it is due`);
        // The holder of the key may be past its TTL with the sweep still to come: answering it would drop the new message.
        const stale = m.dedupeKey ? this.store.expiredDuplicate(queue, m.dedupeKey, now) : undefined;
        if (stale) this.#expire(stale, now);
        // A repeat of a held key adds nothing, so it is answered on a full queue too.
        if (this.#room(q) < 1 && !(m.dedupeKey && this.store.holdsKey(queue, m.dedupeKey))) {
          const own = Number(q.max_depth) > 0 && Number(q.max_depth) <= this.limits.maxQueueDepth;
          throw new QueueError('QUEUE_FULL', `queue "${queue}" would exceed ${own ? `its maxDepth (${q.max_depth})` : `MAX_QUEUE_DEPTH (${this.limits.maxQueueDepth})`}`, { depth, limit: own ? Number(q.max_depth) : this.limits.maxQueueDepth });
        }
        const { row, deduplicated } = this.store.insert({ queue, body: m.body, priority: m.priority ?? 0, dedupeKey: m.dedupeKey ?? null, availableAt: now + delaySec * 1000, expiresAt: ttlSec > 0 ? now + ttlSec * 1000 : null, by: actor }, now);
        return { message: row, deduplicated };
      });
    });
  }

  /**
   * Lease up to `max` due messages, waiting up to `waitSec` for the first one.
   * @param {string} queue
   * @param {{ max?: number, visibilitySec?: number, waitSec?: number }} o
   * @param {AbortSignal} [signal]  The request's own signal (client went away).
   * @returns {Promise<MessageRow[]>}
   */
  async pull(queue, { max = 1, visibilitySec, waitSec = 0 }, signal) {
    const q = this.queue(queue);
    if (q.push_url) throw new QueueError('INVALID_STATE', `queue "${queue}" delivers by push; switch it back with push: null to pull`);
    if (max > this.limits.maxBatch) throw new QueueError('LIMIT_EXCEEDED', `at most ${this.limits.maxBatch} messages per pull`);
    const deadline = this.now() + Math.min(waitSec, this.limits.maxWaitSec) * 1000;
    const leaseMs = (visibilitySec ?? q.visibility_sec) * 1000;
    for (;;) {
      // Nobody is left to receive what would be leased here.
      if (signal?.aborted) return [];
      const current = this.queue(queue);
      // Peek without the write lock first: N idle consumers polling an empty queue must not queue up for it.
      const got = current.paused || !this.store.hasDue(queue, this.now()) ? [] : this.db.transaction(() => this.store.claim(queue, this.now(), max, leaseMs));
      if (got.length) { this.store.bump(queue, 'delivered', got.length); return got; }
      if (this.now() >= deadline || this.stopping.signal.aborted) return [];
      await this.#idle(queue, AbortSignal.any([this.stopping.signal, ...(signal ? [signal] : [])]));
    }
  }

  /** Wait up to POLL_MS, or until something is enqueued into `queue` in this process. @param {string} queue @param {AbortSignal} signal */
  #idle(queue, signal) {
    return new Promise((resolve) => {
      const done = () => { clearTimeout(timer); this.wake.off(queue, done); signal.removeEventListener('abort', done); resolve(undefined); };
      const timer = setTimeout(done, QueueService.POLL_MS);
      this.wake.once(queue, done);
      signal.addEventListener('abort', done, { once: true });
    });
  }

  /** @param {string} queue @param {string} id @param {string} token */
  ack(queue, id, token) {
    this.queue(queue);
    if (!this.store.ack(queue, id, token)) throw this.#lost(queue, id);
    this.store.bump(queue, 'acked', 1);
  }

  /**
   * Ack many leased messages in one call. Each receipt succeeds or fails on its own (`LEASE_LOST`,
   * `MESSAGE_NOT_FOUND`); more than {@link MAX_RECEIPTS} is `413 BATCH_TOO_LARGE`.
   * @param {string} queue
   * @param {{ id: string, leaseToken: string }[]} receipts
   * @returns {{ id: string, ok: boolean, code?: string }[]}
   */
  ackMany(queue, receipts) {
    QueueService.#receipts(receipts);
    this.queue(queue);
    // Each ack is one fenced statement; no outer transaction, so one lost lease never holds up the others.
    return receipts.map((r) => this.#one(r.id, () => this.ack(queue, r.id, r.leaseToken)));
  }

  /**
   * Nack many leased messages with the same `delaySec`/`error`/`dead`; per-receipt outcomes.
   * @param {string} queue
   * @param {{ id: string, leaseToken: string }[]} receipts
   * @param {{ delaySec?: number, error?: string, dead?: boolean }} o
   * @returns {{ id: string, ok: boolean, code?: string, outcome?: 'retry'|'dead' }[]}
   */
  nackMany(queue, receipts, o) {
    QueueService.#receipts(receipts);
    this.queue(queue);
    // nack() opens its own transaction per message (no nesting in Database.transaction).
    return receipts.map((r) => this.#one(r.id, () => this.nack(queue, r.id, r.leaseToken, o)));
  }

  /** @param {unknown[]} receipts */
  static #receipts(receipts) {
    if (receipts.length > QueueService.MAX_RECEIPTS) throw new QueueError('BATCH_TOO_LARGE', `at most ${QueueService.MAX_RECEIPTS} receipts per request`);
  }

  /**
   * One receipt's result: lease errors become a per-item code, anything else is a real failure.
   * @template T @param {string} id @param {() => T} fn
   * @returns {{ id: string, ok: boolean, code?: string, outcome?: T }}
   */
  #one(id, fn) {
    try {
      const outcome = fn();
      return outcome === undefined ? { id, ok: true } : { id, ok: true, outcome };
    } catch (err) {
      if (err instanceof QueueError && (err.code === 'LEASE_LOST' || err.code === 'MESSAGE_NOT_FOUND')) return { id, ok: false, code: err.code };
      throw err;
    }
  }

  /** @param {string} queue @param {string} id @param {string} token @param {number} visibilitySec */
  extend(queue, id, token, visibilitySec) {
    this.queue(queue);
    const until = this.now() + visibilitySec * 1000;
    if (!this.store.extend(queue, id, token, until)) throw this.#lost(queue, id);
    return until;
  }

  /**
   * Give a message back. It is retried after `delaySec` (or the queue's backoff), or becomes a
   * dead letter when its attempts are used up or `dead` is set.
   * @param {string} queue @param {string} id @param {string} token
   * @param {{ delaySec?: number, error?: string, dead?: boolean }} o
   * @returns {'retry'|'dead'}
   */
  nack(queue, id, token, o) {
    return this.#commit(() => this.#nack(queue, id, token, o));
  }

  /** The nack itself, for callers already inside a transaction (the database allows no nesting). @type {QueueService['nack']} */
  #nack(queue, id, token, { delaySec, error, dead = false }) {
    {
      const q = this.queue(queue);
      const m = this.store.get(queue, id);
      if (!m || m.state !== 'leased' || m.lease_token !== token) throw this.#lost(queue, id);
      const now = this.now();
      const err = error ? error.slice(0, 1000) : null;
      const rules = QueueService.rules(q);
      if (dead || m.attempts >= rules.maxAttempts) {
        this.store.bury(queue, id, token, now, err);
        this.#dead(q, /** @type {MessageRow} */ (this.store.get(queue, id)), dead ? 'nack' : 'attempts', now);
        return 'dead';
      }
      this.store.retry(queue, id, token, now + (delaySec !== undefined ? delaySec * 1000 : QueueStore.backoffMs(m.attempts, rules.backoffBaseSec, rules.backoffMaxSec)), err);
      this.store.bump(queue, 'nacked', 1);
      return 'retry';
    }
  }

  /**
   * One nack together with the message as it is afterwards: still in `queue` (retrying, or dead in
   * place), or in the queue's dead-letter queue when the nack moved it there. The HTTP route needs
   * both in one transaction; `nack` alone answers only the outcome.
   * @param {string} queue @param {string} id @param {string} token
   * @param {{ delaySec?: number, error?: string, dead?: boolean }} o
   * @returns {{ outcome: 'retry'|'dead', message: MessageRow }}
   */
  nackOne(queue, id, token, o) {
    return this.#commit(() => {
      const outcome = this.#nack(queue, id, token, o);
      const dlq = this.queue(queue).dead_letter_queue;
      const message = this.store.get(queue, id) ?? (dlq ? this.store.get(dlq, id) : undefined);
      if (!message) throw new QueueError('MESSAGE_NOT_FOUND', `message ${id} is not in "${queue}"`);
      return { outcome, message };
    });
  }

  /**
   * A message that just died (state `dead` in its queue): counted, and moved into the queue's
   * dead-letter queue when one is configured, exists and has room. Without one, or when the
   * dead-letter queue is full or gone, it stays as `dead` in place, as before 1.38.
   * @param {QueueRow} q @param {MessageRow} m @param {MessageOrigin['reason']} reason @param {number} now
   */
  #dead(q, m, reason, now) {
    this.store.bump(q.name, 'dead', 1);
    this.#moveToDlq(q, m, reason, now);
  }

  /** How many more messages the queue may hold: its own `maxDepth` and the server's limit. @param {QueueRow} q */
  #room(q) {
    const max = Number(q.max_depth);
    return Math.min(this.limits.maxQueueDepth, max > 0 ? max : Infinity) - this.store.depth(q.name);
  }

  /**
   * Move a message into the queue's dead-letter queue; false when there is none or it is full.
   * @param {QueueRow} q @param {MessageRow} m @param {MessageOrigin['reason']} reason @param {number} now
   */
  #moveToDlq(q, m, reason, now) {
    const target = q.dead_letter_queue ? this.store.queue(q.dead_letter_queue) : undefined;
    if (!target) return false;
    if (this.#room(target) < 1) return false;
    this.store.moveToDlq(m, target.name, { queue: q.name, attempts: Number(m.attempts), lastError: m.last_error, reason, at: new Date(now).toISOString() }, now);
    this.afterCommit.push(() => { this.dlqMoved.set(q.name, (this.dlqMoved.get(q.name) ?? 0) + 1); });
    this.#arrived(target.name);
    return true;
  }

  /**
   * A ready message whose TTL passed: to the dead-letter queue (reason `expired`), dead in place when
   * that one is full, removed when the queue has none.
   * @param {MessageRow} m @param {number} now
   */
  #expire(m, now) {
    const q = this.store.queue(m.queue);
    this.store.bump(m.queue, 'ttl_expired', 1);
    if (q && this.#moveToDlq(q, m, 'expired', now)) return;
    if (q?.dead_letter_queue) this.store.ttlBury(m.seq, now);
    else this.store.deleteSeq(m.seq);
  }

  /** @param {string} queue @param {string} id */
  #lost(queue, id) {
    return this.store.get(queue, id)
      ? new QueueError('LEASE_LOST', 'the lease token is not current (expired, already acked or held by someone else)')
      : new QueueError('MESSAGE_NOT_FOUND', `message ${id} is not in "${queue}" (acked, deleted or purged)`);
  }

  /** @param {string} queue @param {string} id */
  message(queue, id) {
    this.queue(queue);
    const m = this.store.get(queue, id);
    if (!m) throw new QueueError('MESSAGE_NOT_FOUND', `message ${id} is not in "${queue}"`);
    return m;
  }

  /** A leased message cannot be deleted (its consumer owns it until the lease ends). @param {string} queue @param {string} id */
  deleteMessage(queue, id) {
    const m = this.message(queue, id);
    if (m.state === 'leased') throw new QueueError('INVALID_STATE', 'the message is leased; wait for ack, nack or lease expiry');
    this.store.deleteMessage(queue, id);
  }

  /**
   * Dead letters of this queue back to ready (attempts reset). With `back`, this queue is a
   * dead-letter queue and its ready messages that remember an origin go back to that origin queue
   * instead. A message is skipped (counted in `skipped`) when its origin queue no longer exists or
   * lies outside `allowed`, the caller's queue scope (null = every queue): a scoped key cannot
   * enqueue into a queue it may not touch through the back door of a redrive. It is skipped as well
   * when its origin queue is full, so a redrive never locks the producers out.
   * @param {string} queue @param {string[]|null} ids @param {{ back?: boolean, allowed?: string[]|null }} [o]
   * @returns {{ redriven: number, skipped: number }}
   */
  redrive(queue, ids, { back = false, allowed = null } = {}) {
    this.queue(queue);
    const now = this.now();
    if (!back) {
      return this.#commit(() => {
        const redriven = this.store.redrive(queue, ids, now);
        if (redriven) this.#arrived(queue);
        return { redriven, skipped: 0 };
      });
    }
    return this.#commit(() => {
      const wanted = ids === null ? null : new Set(ids);
      let n = 0;
      let skipped = 0;
      /** @type {Set<string>} */
      const woken = new Set();
      for (const m of this.store.originCandidates(queue)) {
        if (wanted && !wanted.has(m.id)) continue;
        const origin = /** @type {import('../types.js').MessageMeta} */ (JSON.parse(/** @type {string} */ (m.meta))).origin;
        const home = origin && this.store.queue(origin.queue);
        if (!home || (allowed !== null && !allowed.includes(home.name)) || this.#room(home) < 1) { skipped++; continue; }
        if (this.store.moveBack(m, home.name, now)) { n++; this.store.bump(home.name, 'redriven', 1); woken.add(home.name); }
      }
      for (const name of woken) this.#arrived(name);
      return { redriven: n, skipped };
    });
  }

  /**
   * `all` also removes leased messages; their consumers' acks then answer MESSAGE_NOT_FOUND.
   * @param {string} queue @param {'ready'|'dead'|'all'} which
   */
  purge(queue, which) {
    this.queue(queue);
    return this.store.purge(queue, which);
  }

  /** Expired leases back to ready (or dead); messages past their TTL removed; dead letters past retention removed. */
  maintain() {
    const now = this.now();
    const leases = this.reclaim(now);
    const ttl = this.sweepExpired(now);
    const expired = this.store.purgeDead(now - this.limits.deadRetentionDays * 86_400_000);
    this.#announceDead(expired);
    return { ...leases, ttlExpired: ttl, expired };
  }

  /**
   * Leases that ran out: the delivery counts; back to ready with the queue's backoff, or dead
   * when the attempts are used up (push queues follow their own `push.retry`).
   * @param {number} now
   */
  reclaim(now) {
    return this.#commit(() => {
      let retried = 0;
      let buried = 0;
      for (const m of this.store.expiredLeases(now)) {
        const q = this.store.queue(m.queue);
        if (!q) { this.store.deleteSeq(m.seq); continue; }
        const rules = QueueService.rules(q);
        if (m.attempts >= rules.maxAttempts) {
          this.store.expireBury(m.seq, now);
          this.#dead(q, /** @type {MessageRow} */ (this.store.get(q.name, m.id)), 'lease', now);
          buried++;
        } else {
          this.store.expireRetry(m.seq, now + QueueStore.backoffMs(m.attempts, rules.backoffBaseSec, rules.backoffMaxSec));
          this.store.bump(m.queue, 'expired', 1);
          retried++;
        }
      }
      return { retried, buried };
    });
  }

  /**
   * TTL sweep: a ready message past `expiresAt` is removed (counter `ttl_expired`, metric
   * `queue_expired_total`), or moved to the queue's dead-letter queue with reason `expired` when it
   * has one. A leased message is left to its consumer; it expires on the next sweep after it comes back.
   * @param {number} now
   */
  sweepExpired(now) {
    return this.#commit(() => {
      const expired = this.store.expiredMessages(now);
      for (const m of expired) this.#expire(m, now);
      return expired.length;
    });
  }

  /**
   * `ops.queue.dead_letter` per queue whose dead-letter count grew since the last run (one event per queue per run, however many
   * messages died), and `ops.queue.dead_expired` when retention removed dead letters.
   * @param {number} expired
   */
  #announceDead(expired) {
    const seen = this.deadSeen;
    const next = this.store.deadCounts();
    const moved = this.dlqMoved;
    this.dlqMoved = new Map();
    for (const [queue, dead] of next) {
      // In-place dead letters that appeared since the last run, plus messages moved to a dead-letter queue meanwhile.
      const grew = dead - (seen?.get(queue) ?? (seen ? 0 : dead)) + (seen ? (moved.get(queue) ?? 0) : 0);
      if (grew > 0) this.publisher.publish('ops.queue.dead_letter', { queue, count: grew, dead });
    }
    this.deadSeen = next;
    if (expired > 0) this.publisher.publish('ops.queue.dead_expired', { removed: expired, retentionDays: this.limits.deadRetentionDays });
  }

  /** Every queue with depth by state, oldest due age and lifetime counters. */
  stats() {
    const summary = this.store.summary(this.now());
    const items = this.store.queues().map((q) => ({ queue: q, ...(/** @type {any} */ (summary.get(q.name))) }));
    const sum = (/** @type {'ready'|'delayed'|'leased'|'dead'} */ k) => items.reduce((a, i) => a + i[k], 0);
    return { queues: items.length, ready: sum('ready'), delayed: sum('delayed'), leased: sum('leased'), dead: sum('dead'), items };
  }
}
