// Queue and idempotency settings. The handler, the CDK stack and the replay all read them
// from here, so the replay runs with the same numbers the stack would deploy.

export const BATCH_SIZE = 10;
export const FUNCTION_TIMEOUT_SECONDS = 30;

// AWS recommends a visibility timeout of at least six times the function timeout for an
// SQS event source.
export const VISIBILITY_TIMEOUT_SECONDS = 6 * FUNCTION_TIMEOUT_SECONDS;

// After this many receives SQS moves a message to the DLQ. Retries of one message end
// within roughly MAX_RECEIVE_COUNT * VISIBILITY_TIMEOUT_SECONDS.
export const MAX_RECEIVE_COUNT = 5;

// How long a message may wait in the source queue before SQS drops it.
export const QUEUE_RETENTION_SECONDS = 24 * 60 * 60;

// Expiry starts when a record completes, which is after the message was sent, so expiry equal
// to retention covers every SQS redelivery of that message, not only the retry window.
export const IDEMPOTENCY_EXPIRY_SECONDS = QUEUE_RETENTION_SECONDS;
