import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { test } from 'node:test';
import { Config } from '../src/config.js';
import { testEnv } from './helpers.js';

const ecosystem = createRequire(import.meta.url)('../ecosystem.config.cjs').apps[0];

test('shutdown: forceExitMs is derived from the longest in-flight operation and the audit drain budget; PM2 and Docker budgets exceed it', () => {
  const push = { PUSH_SECRETS_KEY: 'ab'.repeat(32) };
  const c = Config.fromEnv(testEnv(push));
  assert.equal(c.forceExitMs, 20_000, 'the default budget the ecosystem comment and READINESS state');
  assert.equal(Config.fromEnv(testEnv()).forceExitMs, 10_000, 'push off: audit drain and margin only');
  assert.equal(Config.fromEnv(testEnv({ ...push, PUSH_TIMEOUT_MS: '120000', AUDIT_DRAIN_MS: '60000' })).forceExitMs, 185_000, 'the largest values validation allows');
  assert.equal(Config.fromEnv(testEnv({ ...push, PUSH_MAX_TIMEOUT_MS: '60000' })).forceExitMs, 70_000, 'a raised per-queue ceiling grows the budget; PUSH_TIMEOUT_MS alone does not shrink it');
  assert.equal(Config.fromEnv(testEnv({ ...push, PUSH_TIMEOUT_MS: '30000' })).push?.maxTimeoutMs, 30_000, 'the ceiling defaults to the server timeout');
  assert.throws(() => Config.fromEnv(testEnv({ ...push, PUSH_TIMEOUT_MS: '30000', PUSH_MAX_TIMEOUT_MS: '20000' })), /PUSH_MAX_TIMEOUT_MS must be >= PUSH_TIMEOUT_MS/);
  assert.ok(ecosystem.kill_timeout > 185_000, 'kill_timeout covers the worst case, PM2 cannot read .env');
  assert.ok(ecosystem.kill_timeout > c.forceExitMs, `kill_timeout ${ecosystem.kill_timeout} must exceed forceExitMs ${c.forceExitMs}`);
  assert.equal(ecosystem.wait_ready, true);
  const dockerfile = readFileSync(new URL('../Dockerfile', import.meta.url), 'utf8');
  assert.match(dockerfile, /^HEALTHCHECK /m);
  assert.match(dockerfile, /^STOPSIGNAL SIGTERM$/m);
  assert.match(dockerfile, new RegExp(`stop -t ${Math.ceil(ecosystem.kill_timeout / 1000)}`), 'the Dockerfile names the same stop budget as PM2');
});
