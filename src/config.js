import { ApiKeyAuth as CoreApiKeyAuth } from '@atc-web/atc-service-core/auth';
import { ConfigError, EnvReader, parseApiKeys, parseAudit, parseTrustedProxies } from '@atc-web/atc-service-core/config';
import { EventPublisher } from './events/event-publisher.js';

/** @typedef {import('./types.js').ApiKey} ApiKey */
/** @typedef {import('./types.js').KeyRole} KeyRole */

export { ConfigError };

/** Validated service configuration. Build with {@link Config.fromEnv}. */
export class Config {
  static MIN_SECRET_LENGTH = 32;
  static QUEUE_PATTERN = /^[a-z][a-z0-9._-]{0,63}$/;

  /** @param {import('./types.js').ConfigValues} v */
  constructor(v) {
    this.port = v.port;
    this.host = v.host;
    this.logLevel = v.logLevel;
    this.trustedProxies = v.trustedProxies;
    this.tls = v.tls;
    this.audit = v.audit;
    this.auditDrainMs = v.auditDrainMs;
    this.webhookOut = v.webhookOut;
    this.bodyLimit = v.bodyLimit;
    this.dbPath = v.dbPath;
    this.dbBackupDir = v.dbBackupDir;
    this.apiKeys = v.apiKeys;
    this.rateLimitMax = v.rateLimitMax;
    this.limits = Object.freeze({ ...v.limits });
    this.push = v.push;
    Object.freeze(this);
  }

  /** Room for the close calls (server, pusher, publisher, database) after the longest operation and the audit drain. */
  static SHUTDOWN_MARGIN_MS = 5_000;

  /**
   * Force-exit budget of a graceful shutdown: long-polls end at once on SIGTERM and plain requests
   * are database-only, so the longest in-flight operation is a push delivery (`PUSH_MAX_TIMEOUT_MS`,
   * the ceiling of any queue's own `push.timeoutMs`, which defaults to `PUSH_TIMEOUT_MS`; 0 when push is off); then the audit drain budget and a margin for the close calls. PM2's
   * `kill_timeout` must exceed it; the ecosystem file assumes the largest values validation allows.
   */
  get forceExitMs() { return (this.push?.maxTimeoutMs ?? 0) + this.auditDrainMs + Config.SHUTDOWN_MARGIN_MS; }

  /** @param {NodeJS.ProcessEnv} [env] @returns {Config} */
  static fromEnv(env = process.env) {
    const r = new EnvReader(env);
    const certPath = r.optional('TLS_CERT_PATH');
    const keyPath = r.optional('TLS_KEY_PATH');
    if (Boolean(certPath) !== Boolean(keyPath)) throw new ConfigError('TLS_CERT_PATH and TLS_KEY_PATH must be set together');
    const maxMessageBytes = r.integer('MAX_MESSAGE_BYTES', 262_144, { min: 256, max: 16_777_216 });
    const maxBatch = r.integer('MAX_BATCH', 100, { min: 1, max: 1_000 });
    return new Config({
      port: r.port('PORT', 3016),
      host: r.optional('HOST') || '0.0.0.0',
      logLevel: r.optional('LOG_LEVEL') || 'info',
      trustedProxies: parseTrustedProxies(r),
      tls: certPath ? { certPath, keyPath } : null,
      audit: parseAudit(r),
      auditDrainMs: r.duration('AUDIT_DRAIN_MS', 5_000, { min: 0, max: 60_000 }),
      webhookOut: EventPublisher.parseEnv(r, ConfigError),
      // A batch of the largest messages must fit, plus JSON overhead, so that an oversized message is
      // answered with MESSAGE_TOO_LARGE rather than a bare 413 from the body parser.
      bodyLimit: r.integer('BODY_LIMIT', Math.max(1_048_576, maxMessageBytes * maxBatch + 65_536), { min: 16_384 }),
      dbPath: r.optional('DB_PATH') || './data/queue.db',
      dbBackupDir: r.optional('DB_BACKUP_DIR') || undefined,
      apiKeys: Config.#parseApiKeys(r.required('QUEUE_API_KEYS')),
      rateLimitMax: r.integer('RATE_LIMIT_MAX', 6_000, { min: 1 }),
      limits: {
        maxMessageBytes,
        maxQueueDepth: r.integer('MAX_QUEUE_DEPTH', 100_000, { min: 1 }),
        maxBatch,
        maxWaitSec: r.integer('MAX_WAIT_SEC', 20, { min: 0, max: 25 }),
        maxQueues: r.integer('MAX_QUEUES', 500, { min: 1 }),
        deadRetentionDays: r.integer('DEAD_RETENTION_DAYS', 14, { min: 1 }),
        reapMs: r.integer('REAP_MS', 1_000, { min: 100 }),
      },
      push: Config.#push(r),
    });
  }

  /**
   * Push delivery: on when `PUSH_SECRETS_KEY` is set (it encrypts the per-queue signing secrets at rest).
   * @param {EnvReader} r @returns {import('./types.js').PushConfig|null}
   */
  static #push(r) {
    const hex = r.optional('PUSH_SECRETS_KEY');
    if (!hex) return null;
    if (!/^[0-9a-fA-F]{64}$/.test(hex)) throw new ConfigError('PUSH_SECRETS_KEY must be 64 hex characters (32 bytes); generate with: openssl rand -hex 32');
    const allowPrivate = r.boolean('PUSH_ALLOW_PRIVATE', false);
    const allowedHosts = r.list('PUSH_ALLOWED_HOSTS', '').map((h) => h.toLowerCase());
    // Private targets only for named hosts: never "any internal address".
    if (allowPrivate && allowedHosts.length === 0) throw new ConfigError('PUSH_ALLOWED_HOSTS is required when PUSH_ALLOW_PRIVATE is true');
    const timeoutMs = r.integer('PUSH_TIMEOUT_MS', 10_000, { min: 500, max: 120_000 });
    // The per-queue ceiling defaults to the server timeout, so the shutdown budget only grows when an
    // operator raises it on purpose; 120 000 stays the hard cap the ecosystem file is sized for.
    const maxTimeoutMs = r.integer('PUSH_MAX_TIMEOUT_MS', timeoutMs, { min: 500, max: 120_000 });
    if (maxTimeoutMs < timeoutMs) throw new ConfigError('PUSH_MAX_TIMEOUT_MS must be >= PUSH_TIMEOUT_MS');
    return {
      secretsKey: Buffer.from(hex, 'hex'),
      allowHttp: r.boolean('PUSH_ALLOW_HTTP', false),
      allowPrivate,
      allowedHosts,
      timeoutMs,
      maxTimeoutMs,
      intervalMs: r.integer('PUSH_INTERVAL_MS', 500, { min: 50, max: 60_000 }),
    };
  }

  /**
   * `id:secret[:role[:queue+queue]]`. Role defaults to `readwrite`; queues to all.
   * @param {string} raw @returns {ApiKey[]}
   */
  static #parseApiKeys(raw) {
    return parseApiKeys(raw, 'QUEUE_API_KEYS', { roles: [...CoreApiKeyAuth.ROLES], scopePattern: Config.QUEUE_PATTERN, scopeNoun: 'queue', minSecretLength: Config.MIN_SECRET_LENGTH })
      .map(({ id, secret, role, scopes }) => ({ id, secret, role: /** @type {KeyRole} */ (role), queues: scopes }));
  }
}
