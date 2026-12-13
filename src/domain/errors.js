/** Domain error with a stable code and the HTTP status the API maps it to. */
export class QueueError extends Error {
  /** @type {Record<string, number>} */
  static STATUS = {
    QUEUE_NOT_FOUND: 404,
    MESSAGE_NOT_FOUND: 404,
    QUEUE_NOT_EMPTY: 409,
    // 429: the producer should back off and retry, like a rate limit (was 409 before 1.38).
    QUEUE_FULL: 429,
    LIMIT_EXCEEDED: 409,
    BATCH_TOO_LARGE: 413,
    LEASE_LOST: 409,
    INVALID_STATE: 409,
    PUSH_DISABLED: 400,
    INVALID_PUSH_URL: 400,
    MESSAGE_TOO_LARGE: 413,
    INVALID_ARGUMENT: 400,
    FORBIDDEN: 403,
  };

  /**
   * @param {keyof typeof QueueError.STATUS} code
   * @param {string} message
   * @param {Record<string, unknown>} [details]
   */
  constructor(code, message, details) {
    super(message);
    this.name = 'QueueError';
    this.code = code;
    this.statusCode = QueueError.STATUS[code];
    this.details = details;
  }
}
