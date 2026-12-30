import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Config, ConfigError } from '../src/config.js';
import { testEnv } from './helpers.js';

test('Config: defaults, roles, queue scopes', () => {
  const c = Config.fromEnv(testEnv({ PORT: '' }));
  assert.equal(c.port, 3016);
  assert.deepEqual(c.apiKeys.map((k) => [k.id, k.role, k.queues]), [['console', 'admin', null], ['app', 'readwrite', null], ['dash', 'read', null], ['mailer', 'write', ['emails']], ['mailops', 'admin', ['emails', 'emails-dlq']]]);
  assert.deepEqual([c.limits.maxMessageBytes, c.limits.maxBatch, c.limits.maxWaitSec, c.limits.deadRetentionDays], [262144, 100, 20, 14]);
  assert.ok(c.bodyLimit >= c.limits.maxMessageBytes * c.limits.maxBatch, 'a full batch of the largest messages fits the body limit');
  assert.ok(Config.fromEnv(testEnv({ MAX_MESSAGE_BYTES: '1048576', MAX_BATCH: '50' })).bodyLimit >= 50 * 1_048_576);
});

test('Config: rejects bad input', () => {
  const bad = (/** @type {Record<string,string>} */ o, /** @type {RegExp} */ re) => assert.throws(() => Config.fromEnv(testEnv(o)), (e) => e instanceof ConfigError && re.test(e.message));
  bad({ QUEUE_API_KEYS: '' }, /QUEUE_API_KEYS is required/);
  bad({ QUEUE_API_KEYS: `a:${'a'.repeat(40)}:owner` }, /must be one of/);
  bad({ QUEUE_API_KEYS: `a:${'a'.repeat(40)}:write:Bad Queue` }, /invalid queue/);
  bad({ MAX_WAIT_SEC: '60' }, /MAX_WAIT_SEC/);
  bad({ TLS_KEY_PATH: '/k.pem' }, /must be set together/);
});

test('Config: WEBHOOK_OUT_URL and WEBHOOK_OUT_API_KEY come together', () => {
  assert.equal(Config.fromEnv(testEnv()).webhookOut, null);
  assert.equal(Config.fromEnv(testEnv({ WEBHOOK_OUT_URL: 'http://h:3009/', WEBHOOK_OUT_API_KEY: 'k' })).webhookOut?.url, 'http://h:3009');
  assert.throws(() => Config.fromEnv(testEnv({ WEBHOOK_OUT_URL: 'http://h' })), ConfigError);
});

test('contract: outbound URLs are https unless ALLOW_INSECURE_URLS=true; PORT 0 only with ALLOW_EPHEMERAL_PORT', () => {
  const strict = { ...testEnv(), ALLOW_INSECURE_URLS: '', ALLOW_EPHEMERAL_PORT: '', PORT: '3016' };
  assert.throws(() => Config.fromEnv({ ...strict, WEBHOOK_OUT_URL: 'http://h:3009', WEBHOOK_OUT_API_KEY: 'k' }), /ALLOW_INSECURE_URLS/);
  assert.equal(Config.fromEnv({ ...strict, WEBHOOK_OUT_URL: 'https://h:3009/', WEBHOOK_OUT_API_KEY: 'k' }).webhookOut?.url, 'https://h:3009');
  assert.throws(() => Config.fromEnv({ ...strict, PORT: '0' }), /ALLOW_EPHEMERAL_PORT/);
});

test('Config: TRUSTED_PROXIES lists the proxies whose headers count, a leftover TRUST_PROXY or TRUST_PROXY_HOPS stops the start', () => {
  const load = (/** @type {Record<string, string>} */ o) => Config.fromEnv(testEnv(o));
  assert.deepEqual(load({}).trustedProxies, []);
  assert.deepEqual(load({ TRUSTED_PROXIES: '127.0.0.1, 10.0.0.0/24' }).trustedProxies, ['127.0.0.1', '10.0.0.0/24']);
  for (const [name, value] of [['TRUST_PROXY', 'true'], ['TRUST_PROXY', 'false'], ['TRUST_PROXY_HOPS', '1'], ['TRUST_PROXY_HOPS', '0'], ['TRUSTED_PROXIES', 'atc-gateway'], ['TRUSTED_PROXIES', '0.0.0.0/0']]) assert.throws(() => load({ [name]: value }), ConfigError);
});
