import { CallError, HttpCaller, NetGuardError, Signer } from '@atc-web/atc-service-core/http';
import { Histogram } from '../metrics/histogram.js';
import { QueueError } from './errors.js';
import { QueueService } from './queue-service.js';

/** @typedef {import('../types.js').QueueRow} QueueRow */
/** @typedef {import('../types.js').MessageRow} MessageRow */

/**
 * Push delivery: for every unpaused queue with a `push_url`, due messages are leased like a pull
 * and POSTed one by one, at most `push_concurrency` per queue at once. A 2xx answer acks the
 * message; anything else (or a timeout) nacks it, so the queue's backoff, `maxAttempts` and dead
 * letters apply exactly as for pulled messages, unless the queue sets its own `push.retry`
 * (attempts and backoff of the push path only) or `push.timeoutMs`. The body is signed with the queue's secret
 * (`x-queue-signature: t=<unix>,v2=<hex HMAC-SHA256 of "<t>.POST\n<path?query>\n<body>">`, the webhook-out
 * format, bound to the receiver's path so a captured signature cannot be replayed against another route);
 * the target is SSRF-checked and its address pinned on every delivery.
 */
export class Pusher {
  static SIGNATURE_HEADER = 'x-queue-signature';
  static USER_AGENT = 'atc-queue/1.0';
  static DURATION_BUCKETS = [0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120];
  static LAG_BUCKETS = [0.1, 0.5, 1, 2, 5, 10, 30, 60, 300, 900, 3600];

  /**
   * @param {object} deps
   * @param {import('./queue-service.js').QueueService} deps.service
   * @param {import('@atc-web/atc-service-core/http').NetGuard} deps.guard
   * @param {import('@atc-web/atc-service-core/secrets').SecretBox} deps.box
   * @param {{ timeoutMs: number, intervalMs: number }} deps.options
   * @param {{ warn: (obj: object, msg: string) => void, error: (obj: object, msg: string) => void }} deps.log
   * @param {(target: import('@atc-web/atc-service-core/http').VettedTarget, body: string, headers: Record<string, string>, timeoutMs: number) => Promise<unknown>} [deps.send]  For tests.
   */
  constructor({ service, guard, box, options, log, send = (t, body, headers, ms) => HttpCaller.send(t, 'POST', headers, body, ms, 'push target') }) {
    this.service = service;
    this.guard = guard;
    this.box = box;
    this.options = options;
    this.log = log;
    this.send = send;
    /** @type {Map<string, number>} deliveries in flight per queue */
    this.inFlight = new Map();
    /** @type {Set<Promise<void>>} */
    this.pending = new Set();
    /** @type {NodeJS.Timeout|null} */
    this.timer = null;
    this.stopped = true;
    this.counters = { delivered: 0, failed: 0 };
    /** Seconds one delivery took, per queue. */
    this.duration = new Histogram('queue_push_duration_seconds', 'Seconds a push delivery took (request start to answer or failure), by queue.', 'queue', Pusher.DURATION_BUCKETS);
    /** Seconds between a message becoming due and its push starting, per queue. */
    this.lag = new Histogram('queue_push_lag_seconds', 'Seconds between a message becoming due and its push delivery starting, by queue.', 'queue', Pusher.LAG_BUCKETS);
    /** Runs inside the call that brought the message, which is committed by now: a failure here must not fail that call. */
    this.onWake = (/** @type {string} */ queue) => {
      try {
        const q = this.service.store.queue(queue);
        if (q?.push_url && !q.paused) this.#fill(q);
      } catch (err) {
        this.log.error({ queue, err }, 'push could not start on arrival; the next scan retries');
      }
    };
  }

  start() {
    this.stopped = false;
    this.timer = setInterval(() => this.tick(), this.options.intervalMs);
    this.timer.unref();
    this.service.enqueued.on('queue', this.onWake);
    this.tick();
    return this;
  }

  /** Stop taking messages and wait for deliveries in flight (bounded by PUSH_TIMEOUT_MS). */
  async stop() {
    this.stopped = true;
    if (this.timer) clearInterval(this.timer);
    this.service.enqueued.off('queue', this.onWake);
    await Promise.allSettled([...this.pending]);
  }

  /** One scan over every push queue. */
  tick() {
    if (this.stopped) return;
    try {
      for (const q of this.service.store.pushQueues()) this.#fill(q);
    } catch (err) {
      this.log.error({ err }, 'push scan failed; the next one retries');
    }
  }

  /** @param {QueueRow} q */
  #fill(q) {
    if (this.stopped) return;
    const free = q.push_concurrency - (this.inFlight.get(q.name) ?? 0);
    if (free <= 0) return;
    const now = this.service.now();
    if (!this.service.store.hasDue(q.name, now)) return;
    // The lease outlives the delivery timeout, so a slow target never sees the same message twice at once.
    const leaseMs = Math.max(q.visibility_sec * 1000, QueueService.pushTimeoutMs(q, this.options.timeoutMs) + 5_000);
    const got = this.service.db.transaction(() => this.service.store.claim(q.name, now, free, leaseMs));
    if (!got.length) return;
    this.service.store.bump(q.name, 'delivered', got.length);
    for (const m of got) {
      this.inFlight.set(q.name, (this.inFlight.get(q.name) ?? 0) + 1);
      // Nothing may escape this chain: an unhandled rejection would take the whole process down through
      // Lifecycle. A delivery whose outcome could not be recorded keeps its lease and is redelivered when
      // the lease expires.
      const p = this.#deliver(q, m)
        .catch((err) => this.log.error({ queue: q.name, messageId: m.id, err }, 'push outcome could not be recorded; the lease expires and the message is redelivered'))
        .finally(() => {
          this.inFlight.set(q.name, (this.inFlight.get(q.name) ?? 1) - 1);
          this.pending.delete(p);
          try {
            const fresh = this.service.store.queue(q.name);
            if (fresh?.push_url && !fresh.paused) this.#fill(fresh);
          } catch (err) {
            this.log.error({ queue: q.name, err }, 'push refill failed; the next scan retries');
          }
        });
      this.pending.add(p);
    }
  }

  /** @param {QueueRow} q @param {MessageRow} m */
  async #deliver(q, m) {
    const body = JSON.stringify({ id: m.id, queue: q.name, attempt: Number(m.attempts), priority: Number(m.priority), enqueuedAt: new Date(m.enqueued_at).toISOString(), body: JSON.parse(m.body) });
    const token = /** @type {string} */ (m.lease_token);
    const started = this.service.now();
    this.lag.observe(q.name, Math.max(0, started - Number(m.available_at)) / 1000);
    try {
      // One budget for the delivery: the address lookup races it and its time is taken from the request,
      // so a hanging resolver cannot hold the lease (timeout + 5 s) past its end.
      const timeoutMs = QueueService.pushTimeoutMs(q, this.options.timeoutMs);
      const lookupStarted = performance.now();
      const target = await this.guard.resolve(/** @type {string} */ (q.push_url), { signal: AbortSignal.timeout(timeoutMs) });
      const left = Math.floor(timeoutMs - (performance.now() - lookupStarted));
      if (left <= 0) throw new NetGuardError('TIMEOUT', `push target: the address lookup used the ${timeoutMs} ms budget`, { retryable: true, statusCode: 504 });
      const secret = this.box.open(/** @type {string} */ (q.push_secret));
      await this.#send(target, body, {
        'content-type': 'application/json',
        'content-length': String(Buffer.byteLength(body)),
        'user-agent': Pusher.USER_AGENT,
        'x-queue-name': q.name,
        'x-queue-message-id': m.id,
        'x-queue-attempt': String(m.attempts),
        [Pusher.SIGNATURE_HEADER]: Signer.sign(body, Math.floor(this.service.now() / 1000), [secret], { method: 'POST', path: `${target.url.pathname}${target.url.search}` }),
      }, left, timeoutMs);
    } catch (err) {
      this.duration.observe(q.name, Math.max(0, this.service.now() - started) / 1000);
      this.counters.failed++;
      const e = /** @type {CallError & { code?: string }} */ (err);
      const reason = (e.httpStatus ? `HTTP ${e.httpStatus}: ` : '') + (e.message ?? String(err));
      this.log.warn({ queue: q.name, messageId: m.id, attempt: m.attempts, err: reason }, 'push delivery failed');
      this.#settle(() => this.service.nack(q.name, m.id, token, { error: reason }));
      return;
    }
    // Recording the outcome is outside the try above: a database error here is not a failed delivery
    // (the target did get the message) and must not be answered with a nack carrying a misleading error.
    this.duration.observe(q.name, Math.max(0, this.service.now() - started) / 1000);
    this.counters.delivered++;
    this.#settle(() => this.service.ack(q.name, m.id, token));
  }

  /**
   * The request runs on what the address lookup left of the budget; a timeout names the queue's own.
   * @param {import('@atc-web/atc-service-core/http').VettedTarget} target @param {string} body
   * @param {Record<string, string>} headers @param {number} left @param {number} timeoutMs
   */
  async #send(target, body, headers, left, timeoutMs) {
    try {
      return await this.send(target, body, headers, left);
    } catch (err) {
      if (err instanceof CallError && err.code === 'TIMEOUT') throw new CallError(`push target timed out after ${timeoutMs}ms`, { retryable: true, code: 'TIMEOUT' });
      throw err;
    }
  }

  /** The lease may be gone (queue purged or deleted meanwhile); that is not an error here. @param {() => unknown} fn */
  #settle(fn) {
    try {
      fn();
    } catch (err) {
      if (!(err instanceof QueueError && (err.code === 'LEASE_LOST' || err.code === 'MESSAGE_NOT_FOUND' || err.code === 'QUEUE_NOT_FOUND'))) throw err;
    }
  }
}
