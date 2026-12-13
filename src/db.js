import { Database as CoreDatabase } from '@atc-web/atc-service-core/db';

/** SQLite connection with schema migrations applied on open. */
export class Database extends CoreDatabase {
  static MIGRATIONS = [
    `
    CREATE TABLE queues (
      name             TEXT PRIMARY KEY,
      description      TEXT NOT NULL DEFAULT '',
      visibility_sec   INTEGER NOT NULL,
      max_attempts     INTEGER NOT NULL,
      backoff_base_sec INTEGER NOT NULL,
      backoff_max_sec  INTEGER NOT NULL,
      paused           INTEGER NOT NULL DEFAULT 0,
      created_by       TEXT NOT NULL,
      created_at       INTEGER NOT NULL,
      updated_at       INTEGER NOT NULL
    );

    -- An acked message is deleted; dead letters stay (state 'dead') until redriven, purged or expired.
    CREATE TABLE messages (
      seq          INTEGER PRIMARY KEY AUTOINCREMENT,
      id           TEXT NOT NULL UNIQUE,
      queue        TEXT NOT NULL REFERENCES queues(name) ON DELETE CASCADE,
      body         TEXT NOT NULL,
      priority     INTEGER NOT NULL DEFAULT 0,
      dedupe_key   TEXT,
      state        TEXT NOT NULL CHECK (state IN ('ready', 'leased', 'dead')),
      attempts     INTEGER NOT NULL DEFAULT 0,
      available_at INTEGER NOT NULL,
      lease_token  TEXT,
      lease_until  INTEGER,
      last_error   TEXT,
      enqueued_by  TEXT NOT NULL,
      enqueued_at  INTEGER NOT NULL,
      dead_at      INTEGER
    );
    CREATE INDEX messages_ready ON messages (queue, state, priority DESC, available_at, seq);
    CREATE INDEX messages_lease ON messages (state, lease_until);
    CREATE UNIQUE INDEX messages_dedupe ON messages (queue, dedupe_key) WHERE dedupe_key IS NOT NULL;

    -- Lifetime counters per queue (enqueued, acked, nacked, dead-lettered, redriven).
    CREATE TABLE counters (
      queue TEXT NOT NULL REFERENCES queues(name) ON DELETE CASCADE,
      name  TEXT NOT NULL,
      value INTEGER NOT NULL DEFAULT 0,
      PRIMARY KEY (queue, name)
    );
    `,
    `
    -- Push delivery (PUSH_SECRETS_KEY): due messages are POSTed to push_url, signed with the sealed push_secret.
    ALTER TABLE queues ADD COLUMN push_url TEXT;
    ALTER TABLE queues ADD COLUMN push_secret TEXT;
    ALTER TABLE queues ADD COLUMN push_concurrency INTEGER NOT NULL DEFAULT 1;
    `,
    `
    -- 1.38: message TTL, dead-letter queues, per-queue depth cap and a push retry policy of its own.
    -- default_ttl_sec 0 = messages do not expire; dead_letter_queue NULL = dead messages stay in this
    -- table (state 'dead'); max_depth 0 = only MAX_QUEUE_DEPTH applies; push_retry JSON
    -- {maxAttempts, backoffBaseSec, backoffCapSec} or NULL = the queue's pull settings; push_timeout_ms
    -- NULL = PUSH_TIMEOUT_MS.
    ALTER TABLE queues ADD COLUMN default_ttl_sec INTEGER NOT NULL DEFAULT 0;
    ALTER TABLE queues ADD COLUMN dead_letter_queue TEXT;
    ALTER TABLE queues ADD COLUMN max_depth INTEGER NOT NULL DEFAULT 0;
    ALTER TABLE queues ADD COLUMN push_retry TEXT;
    ALTER TABLE queues ADD COLUMN push_timeout_ms INTEGER;
    -- expires_at NULL = never; meta JSON carries the origin of a message moved to a dead-letter queue.
    ALTER TABLE messages ADD COLUMN expires_at INTEGER;
    ALTER TABLE messages ADD COLUMN meta TEXT;
    CREATE INDEX messages_expires ON messages (expires_at) WHERE expires_at IS NOT NULL;
    `,
  ];
}
