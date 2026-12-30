import { Config } from './config.js';
import { AuditClient } from '@atc-web/atc-service-core/audit';
import { EventPublisher } from '@atc-web/atc-service-core/events';
import { Lifecycle } from '@atc-web/atc-service-core/lifecycle';
import { readServiceVersion } from '@atc-web/atc-service-core/fastify';
import { Database } from './db.js';
import { QueueService } from './domain/queue-service.js';
import { QueueApi } from './http/queue-api.js';
import { QueueStore } from './store/queue-store.js';
import { NetGuard } from '@atc-web/atc-service-core/http';
import { SecretBox } from '@atc-web/atc-service-core/secrets';
import { Pusher } from './domain/pusher.js';

/** Composition root: wires configuration, storage, domain and HTTP, runs the lease reaper, owns the lifecycle. */
export class Application {
  /** @param {Config} config */
  constructor(config) {
    this.config = config;
    this.version = readServiceVersion(import.meta.url);
    this.audit = new AuditClient({ target: config.audit });
    this.publisher = new EventPublisher({ source: 'atc-queue', target: config.webhookOut });
    this.db = new Database(config.dbPath, { backupDir: config.dbBackupDir });
    this.store = new QueueStore(this.db);
    const p = config.push;
    const push = p ? { guard: new NetGuard({ allowHttp: p.allowHttp, allowPrivate: p.allowPrivate, allowedHosts: p.allowedHosts }), box: new SecretBox(p.secretsKey) } : null;
    this.service = new QueueService({ db: this.db, store: this.store, limits: config.limits, publisher: this.publisher, push });
    if (p) this.service.pushMaxTimeoutMs = p.maxTimeoutMs;
    this.pusher = p && push ? new Pusher({ service: this.service, guard: push.guard, box: push.box, options: { timeoutMs: p.timeoutMs, intervalMs: p.intervalMs }, log: /** @type {any} */ (console) }) : null;
    /** @type {import('fastify').FastifyInstance|null} */
    this.app = null;
    /** @type {NodeJS.Timeout|null} */
    this.timer = null;
    /** @type {(reason: string) => Promise<void>} */
    this.shutdown = async () => {};
  }

  /** Build from `process.env`; exits with a readable message on bad configuration. */
  static fromEnv() {
    try {
      return new Application(Config.fromEnv());
    } catch (err) {
      if (err instanceof Error && err.name === 'ConfigError') {
        console.error(`configuration error: ${err.message}`);
        process.exit(1);
      }
      throw err;
    }
  }

  async start() {
    const { config } = this;
    const app = await new QueueApi({ config, audit: this.audit, publisher: this.publisher, service: this.service, pusher: this.pusher, db: this.db, version: this.version }).build();
    this.app = app;
    const maintain = () => {
      try {
        const r = this.service.maintain();
        if (r.retried || r.buried || r.expired) app.log.info(r, 'queue maintenance');
      } catch (err) { app.log.error({ err }, 'queue maintenance failed'); }
    };
    maintain();
    this.timer = setInterval(maintain, config.limits.reapMs);
    this.timer.unref();
    const { shutdown } = Lifecycle.install({
      // Order and budget: core README "Shutdown order"; forceExitMs is derived in Config, kill_timeout in ecosystem.config.cjs exceeds it.
      forceExitMs: config.forceExitMs,
      log: app.log,
      steps: [
        () => { if (this.timer) clearInterval(this.timer); this.service.stopping.abort(); },
        () => this.app?.close(),
        () => this.pusher?.stop(),
        () => this.publisher.close(),
        async () => { const left = await this.audit.drain({ timeoutMs: config.auditDrainMs }); if (left.pending) app.log.warn(left, 'audit backlog not delivered within AUDIT_DRAIN_MS; the remaining events are lost'); },
        () => this.audit.close(),
        () => this.db.close(),
      ],
    });
    this.shutdown = shutdown;
    this.audit.logger = app.log;
    this.publisher.logger = app.log;
    this.audit.start();
    await app.listen({ port: config.port, host: config.host });
    app.log.info({ tls: config.tls !== null, queues: this.store.queueCount() }, config.tls ? 'serving HTTPS' : 'serving plain HTTP, terminate TLS at a reverse proxy');
    if (this.pusher) { this.pusher.log = app.log.child({ component: 'push' }); this.pusher.start(); }
    if (process.send) process.send('ready'); // PM2 wait_ready
  }
}
