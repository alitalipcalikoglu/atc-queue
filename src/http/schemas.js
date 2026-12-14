/** JSON Schemas for the HTTP surface. */
export class Schemas {
  static name = { type: 'string', pattern: '^[a-z][a-z0-9._-]{0,63}$' };
  static id = { type: 'string', pattern: '^msg_[0-9a-z]{6,12}[0-9a-f]{16}$' };
  static token = { type: 'string', pattern: '^[0-9a-f-]{36}$' };
  static sec = (/** @type {number} */ max) => ({ type: 'integer', minimum: 0, maximum: max });

  static putQueue = {
    type: 'object', additionalProperties: false,
    properties: {
      description: { type: 'string', maxLength: 500 },
      visibilitySec: { type: 'integer', minimum: 1, maximum: 43_200 },
      maxAttempts: { type: 'integer', minimum: 1, maximum: 100 },
      backoffBaseSec: { type: 'integer', minimum: 0, maximum: 86_400 },
      backoffMaxSec: { type: 'integer', minimum: 0, maximum: 604_800 },
      paused: { type: 'boolean' },
      defaultTtlSec: { type: 'integer', minimum: 0, maximum: 31_536_000 },
      deadLetterQueue: { type: ['string', 'null'], pattern: '^[a-z][a-z0-9._-]{0,63}$' },
      maxDepth: { type: 'integer', minimum: 0, maximum: 100_000_000 },
      push: {
        anyOf: [
          { type: 'null' },
          {
            type: 'object', additionalProperties: false, required: ['url'],
            properties: {
              url: { type: 'string', minLength: 8, maxLength: 2_048 }, secret: { type: 'string', minLength: 32, maxLength: 256 }, concurrency: { type: 'integer', minimum: 1, maximum: 32 },
              retry: { type: ['object', 'null'], additionalProperties: false, required: ['maxAttempts'], properties: { maxAttempts: { type: 'integer', minimum: 1, maximum: 100 }, backoffBaseSec: { type: 'integer', minimum: 0, maximum: 86_400 }, backoffCapSec: { type: 'integer', minimum: 0, maximum: 604_800 } } },
              timeoutMs: { type: ['integer', 'null'], minimum: 500, maximum: 120_000 },
            },
          },
        ],
      },
    },
  };
  static message = {
    type: 'object', additionalProperties: false, required: ['body'],
    properties: { body: {}, delaySec: Schemas.sec(1_209_600), priority: { type: 'integer', minimum: -100, maximum: 100 }, dedupeKey: { type: 'string', minLength: 1, maxLength: 200 }, ttlSec: { type: 'integer', minimum: 0, maximum: 31_536_000 } },
  };
  static batch = { type: 'object', additionalProperties: false, required: ['messages'], properties: { messages: { type: 'array', minItems: 1, maxItems: 1_000, items: Schemas.message } } };
  static pull = { type: 'object', additionalProperties: false, properties: { max: { type: 'integer', minimum: 1, maximum: 1_000 }, visibilitySec: { type: 'integer', minimum: 1, maximum: 43_200 }, waitSec: Schemas.sec(25) } };

  /**
   * `pull` bounded by the configured `MAX_BATCH`, so that `max` over the limit is a `400 VALIDATION_FAILED`
   * like any other shape error; a batch over `MAX_BATCH` is `413 BATCH_TOO_LARGE` from the domain (the
   * platform's one code for an oversize batch), the schema keeps only the absolute cap.
   * @param {number} maxBatch
   */
  static bounded(maxBatch) {
    return {
      // `batch` keeps the absolute cap only: over the configured MAX_BATCH the service answers 413 BATCH_TOO_LARGE.
      batch: Schemas.batch,
      pull: { ...Schemas.pull, properties: { ...Schemas.pull.properties, max: { type: 'integer', minimum: 1, maximum: maxBatch } } },
    };
  }
  static ack = { type: 'object', additionalProperties: false, required: ['leaseToken'], properties: { leaseToken: Schemas.token } };
  static nack = { type: 'object', additionalProperties: false, required: ['leaseToken'], properties: { leaseToken: Schemas.token, delaySec: Schemas.sec(1_209_600), error: { type: 'string', maxLength: 1_000 }, dead: { type: 'boolean' } } };
  static extend = { type: 'object', additionalProperties: false, required: ['leaseToken', 'visibilitySec'], properties: { leaseToken: Schemas.token, visibilitySec: { type: 'integer', minimum: 1, maximum: 43_200 } } };
  static redrive = { type: 'object', additionalProperties: false, properties: { ids: { type: 'array', minItems: 1, maxItems: 1_000, items: Schemas.id }, all: { const: true }, back: { type: 'boolean' } } };
  // Receipts keep the absolute cap only: over QueueService.MAX_RECEIPTS the service answers 413 BATCH_TOO_LARGE.
  static receipts = { type: 'array', minItems: 1, maxItems: 1_000, items: { type: 'object', additionalProperties: false, required: ['id', 'leaseToken'], properties: { id: Schemas.id, leaseToken: Schemas.token } } };
  static ackMany = { type: 'object', additionalProperties: false, required: ['receipts'], properties: { receipts: Schemas.receipts } };
  static nackMany = { type: 'object', additionalProperties: false, required: ['receipts'], properties: { receipts: Schemas.receipts, delaySec: Schemas.sec(1_209_600), error: { type: 'string', maxLength: 1_000 }, dead: { type: 'boolean' } } };
  static purge = { type: 'object', additionalProperties: false, required: ['state'], properties: { state: { type: 'string', enum: ['ready', 'dead', 'all'] } } };

  static queueParams = { type: 'object', properties: { name: Schemas.name }, required: ['name'] };
  static messageParams = { type: 'object', properties: { name: Schemas.name, id: Schemas.id }, required: ['name', 'id'] };
  static listQuery = { type: 'object', additionalProperties: false, properties: { state: { type: 'string', enum: ['ready', 'delayed', 'leased', 'dead'] }, limit: { type: 'string', pattern: '^([1-9]|[1-9][0-9]|1[0-9][0-9]|200)$' }, cursor: { type: 'string', minLength: 1, maxLength: 512 } } };
  static deleteQuery = { type: 'object', additionalProperties: false, properties: { force: { type: 'string', enum: ['true', 'false'] } } };
}
