import 'reflect-metadata';
import type { INestApplicationContext } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import type { SQSEvent } from 'aws-lambda';
import { AppModule } from './app.module.js';
import { CardStore, EventPublisher, parseRevision } from './cards.js';

// A common first version of the same consumer, kept for comparison: blind writes, no
// idempotency, and any error fails the whole batch, so SQS redelivers every record in it,
// including the ones that were already written and published.

let cached: Promise<{ app: INestApplicationContext }> | undefined;

export function getContext(): Promise<{ app: INestApplicationContext }> {
  cached ??= NestFactory.createApplicationContext(AppModule, { logger: false }).then((app) => ({ app }));
  return cached;
}

export async function handler(event: SQSEvent): Promise<void> {
  const { app } = await getContext();
  const store = app.get(CardStore);
  const events = app.get(EventPublisher);
  for (const record of event.Records) {
    const card = parseRevision(record.body);
    store.put(card);
    await events.publish({ cardId: card.cardId, revision: card.revision, messageId: record.messageId });
  }
}

export async function resetContext(): Promise<void> {
  const current = cached;
  cached = undefined;
  await (await current)?.app.close();
}
