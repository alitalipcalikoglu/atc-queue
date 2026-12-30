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
    `
    -- Messages per queue and state, kept by triggers in the same transaction as the message itself, so the
    -- depth limits and the maintenance run read a few rows instead of counting the queue.
    CREATE TABLE message_counts (
      queue TEXT NOT NULL REFERENCES queues(name) ON DELETE CASCADE,
      state TEXT NOT NULL,
      n     INTEGER NOT NULL,
      PRIMARY KEY (queue, state)
    ) WITHOUT ROWID;
    INSERT INTO message_counts (queue, state, n) SELECT queue, state, COUNT(*) FROM messages GROUP BY queue, state;
    CREATE TRIGGER messages_count_insert AFTER INSERT ON messages BEGIN
      INSERT INTO message_counts (queue, state, n) VALUES (NEW.queue, NEW.state, 1) ON CONFLICT (queue, state) DO UPDATE SET n = n + 1;
    END;
    CREATE TRIGGER messages_count_delete AFTER DELETE ON messages BEGIN
      UPDATE message_counts SET n = n - 1 WHERE queue = OLD.queue AND state = OLD.state;
    END;
    CREATE TRIGGER messages_count_move AFTER UPDATE OF queue, state ON messages WHEN NEW.queue <> OLD.queue OR NEW.state <> OLD.state BEGIN
      UPDATE message_counts SET n = n - 1 WHERE queue = OLD.queue AND state = OLD.state;
      INSERT INTO message_counts (queue, state, n) VALUES (NEW.queue, NEW.state, 1) ON CONFLICT (queue, state) DO UPDATE SET n = n + 1;
    END;
    -- "Is anything due?" and "what is delayed?" without walking every waiting message; dead letters by age for retention.
    CREATE INDEX messages_due ON messages (queue, available_at) WHERE state = 'ready';
    CREATE INDEX messages_dead ON messages (dead_at) WHERE state = 'dead';
    `,
  ];
}
