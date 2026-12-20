import 'reflect-metadata';
import { BatchProcessor, EventType, processPartialResponse } from '@aws-lambda-powertools/batch';
import { IdempotencyConfig, makeIdempotent } from '@aws-lambda-powertools/idempotency';
import { BasePersistenceLayer } from '@aws-lambda-powertools/idempotency/persistence';
import { NestFactory } from '@nestjs/core';
import type { Context, SQSBatchResponse, SQSEvent, SQSRecord } from 'aws-lambda';
import { AppModule } from './app.module.js';
import { CardRevisionService, parseRevision } from './cards.js';
import { IDEMPOTENCY_EXPIRY_SECONDS } from './config.js';

// The key is the revision, not the SQS messageId. A redelivery keeps its messageId, but a
// producer that sends the same revision twice gets a new one. Leaving the key unset would
// hash the whole record, whose receiptHandle changes on every delivery.
const idempotencyConfig = new IdempotencyConfig({
  eventKeyJmesPath: 'powertools_json(body).[cardId, revision]',
  expiresAfterSeconds: IDEMPOTENCY_EXPIRY_SECONDS,
  throwOnNoIdempotencyKey: true,
});

const processor = new BatchProcessor(EventType.SQS);

async function bootstrap() {
  const app = await NestFactory.createApplicationContext(AppModule, { logger: false });
  const revisions = app.get(CardRevisionService);
  const persistenceStore = app.get(BasePersistenceLayer);

  const processRecord = async (record: SQSRecord) => {
    const card = parseRevision(record.body);
    const outcome = await revisions.apply(card, record.messageId);
    return { cardId: card.cardId, revision: card.revision, outcome };
  };

  // A completed (cardId, revision) returns its stored result instead of running again.
  // A record that throws has its idempotency record deleted, so its retry runs normally.
  const handleRecord = makeIdempotent(processRecord, { persistenceStore, config: idempotencyConfig });

  return { app, handleRecord };
}

// Bootstrapped once per execution environment; warm invocations reuse the same context.
let cached: ReturnType<typeof bootstrap> | undefined;

export function getContext(): ReturnType<typeof bootstrap> {
  cached ??= bootstrap().catch((error: unknown) => {
    cached = undefined; // let the next invocation try again instead of caching the failure
    throw error;
  });
  return cached;
}

export async function handler(event: SQSEvent, context: Context): Promise<SQSBatchResponse> {
  const { handleRecord } = await getContext();
  idempotencyConfig.registerLambdaContext(context);
  // Failed records go back to the queue on their own; the rest of the batch is deleted.
  // Sequential processing keeps arrival order within a batch.
  return processPartialResponse(event, handleRecord, processor, {
    context,
    processInParallel: false,
  });
}

/** Closes the cached context. The replay and tests use it to start from empty in-memory state. */
export async function resetContext(): Promise<void> {
  const current = cached;
  cached = undefined;
  await (await current)?.app.close();
}
