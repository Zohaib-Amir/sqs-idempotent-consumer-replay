import type { INestApplicationContext } from '@nestjs/common';
import type { Context, SQSBatchResponse, SQSEvent, SQSRecord } from 'aws-lambda';
import { CardStore, EventPublisher, type CardUpdated } from '../src/cards.js';
import { BATCH_SIZE, MAX_RECEIVE_COUNT } from '../src/config.js';
import * as hardened from '../src/handler.js';
import * as naive from '../src/naive-handler.js';
import { lambdaContext, sqsEvent, sqsRecord } from './sqs.js';

// A seeded model of an SQS standard queue feeding a Lambda consumer: at-least-once and
// unordered delivery, batch retries and a DLQ. Every message is simulated.

export const MESSAGES = 500;
export const CARDS = 25;
export const RATES = {
  duplicate: 0.06, // SQS delivers the same message again, with the same messageId
  resend: 0.02, // the producer sends the same revision again, with a new messageId
  delay: 0.1, // the message is overtaken by up to 40 later ones
  transient: 0.03, // a publish attempt fails, so the record has to be retried
};

/** What the replay needs from a handler module. src/handler.ts and src/naive-handler.ts both fit. */
export interface Consumer {
  handler(event: SQSEvent, context: Context): Promise<SQSBatchResponse | void>;
  getContext(): Promise<{ app: INestApplicationContext }>;
  resetContext(): Promise<void>;
}

interface Message {
  messageId: string;
  body: string;
}

export interface Scenario {
  seed: number;
  deliveries: Message[]; // first-pass delivery order, duplicates included
  poisonId: string;
  latest: Map<string, number>; // newest revision of each card
  injected: { duplicates: number; resends: number; outOfOrder: number };
}

export interface Outcome {
  deliveries: number;
  duplicateSideEffects: number;
  staleApplied: number;
  cardsBehind: number;
  goodRedelivered: number;
  dlq: number;
}

// mulberry32: a small seeded PRNG, so a seed always produces the same run.
function prng(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

// Depends only on (seed, messageId, attempt), so both handlers meet the same fault on the
// same attempt of the same message.
function transientFault(seed: number, messageId: string, attempt: number): boolean {
  let hash = 2166136261; // FNV-1a
  for (const char of `${seed}:${messageId}:${attempt}`) hash = Math.imul(hash ^ char.charCodeAt(0), 16777619);
  return prng(hash)() < RATES.transient;
}

export function buildScenario(seed: number): Scenario {
  const rand = prng(seed);
  const latest = new Map<string, number>();
  const poisonIndex = Math.floor(rand() * MESSAGES);
  const messages: Message[] = [];
  for (let i = 0; i < MESSAGES; i++) {
    const messageId = `sim-msg-${String(i).padStart(3, '0')}`;
    if (i === poisonIndex) {
      messages.push({ messageId, body: '{"cardId":"sim-card-00","revision":' }); // a truncated line
      continue;
    }
    const cardId = `sim-card-${String(1 + Math.floor(rand() * CARDS)).padStart(2, '0')}`;
    const revision = (latest.get(cardId) ?? 0) + 1;
    latest.set(cardId, revision);
    const fields = { title: `Simulated card ${cardId}`, items: 1 + Math.floor(rand() * 20) };
    messages.push({ messageId, body: JSON.stringify({ cardId, revision, fields }) });
  }

  const slots: Array<{ message: Message; at: number }> = [];
  const injected = { duplicates: 0, resends: 0, outOfOrder: 0 };
  messages.forEach((message, i) => {
    slots.push({ message, at: rand() < RATES.delay ? i + 1 + rand() * 40 : i });
    if (rand() < RATES.duplicate && i !== poisonIndex) {
      injected.duplicates++;
      slots.push({ message, at: i + 10 + rand() * 50 });
    }
    if (rand() < RATES.resend && i !== poisonIndex) {
      injected.resends++;
      slots.push({ message: { ...message, messageId: `${message.messageId}-resend` }, at: i + 10 + rand() * 50 });
    }
  });
  const deliveries = slots.sort((a, b) => a.at - b.at).map((slot) => slot.message);

  const newest = new Map<string, number>();
  for (const { messageId, body } of deliveries) {
    if (messageId === messages[poisonIndex].messageId) continue;
    const { cardId, revision } = JSON.parse(body) as { cardId: string; revision: number };
    if (revision < (newest.get(cardId) ?? 0)) injected.outOfOrder++;
    else newest.set(cardId, revision);
  }
  return { seed, deliveries, poisonId: messages[poisonIndex].messageId, latest, injected };
}

export async function runConsumer(consumer: Consumer, scenario: Scenario): Promise<Outcome> {
  await consumer.resetContext();
  const { app } = await consumer.getContext();
  const store = app.get(CardStore);
  const events = app.get(EventPublisher);
  const receives = new Map<string, number>();
  const faulty = (messageId: string) => transientFault(scenario.seed, messageId, receives.get(messageId) ?? 0);
  events.failWhen = (event) => faulty(event.messageId);

  const queue = [...scenario.deliveries];
  let deliveries = 0;
  let goodRedelivered = 0;
  let dlq = 0;
  while (queue.length > 0) {
    const batch = queue.splice(0, BATCH_SIZE);
    const records = batch.map(({ messageId, body }) => {
      const count = (receives.get(messageId) ?? 0) + 1;
      receives.set(messageId, count);
      return sqsRecord(messageId, body, count);
    });
    deliveries += records.length;
    const failed = await failedMessageIds(consumer, records);
    for (const message of batch) {
      if (!failed.has(message.messageId)) continue;
      // A message that did not fail itself only comes back because its batch failed.
      if (message.messageId !== scenario.poisonId && !faulty(message.messageId)) goodRedelivered++;
      // SQS would hide it for the visibility timeout; here it rejoins the back of the queue.
      if ((receives.get(message.messageId) ?? 0) >= MAX_RECEIVE_COUNT) dlq++;
      else queue.push(message);
    }
  }

  const outcome: Outcome = {
    deliveries,
    duplicateSideEffects: countDuplicates(events.published),
    staleApplied: countStale(store.writes),
    cardsBehind: [...scenario.latest].filter(([cardId, revision]) => store.get(cardId)?.revision !== revision).length,
    goodRedelivered,
    dlq,
  };
  await consumer.resetContext();
  return outcome;
}

async function failedMessageIds(consumer: Consumer, records: SQSRecord[]): Promise<Set<string>> {
  try {
    const response = await consumer.handler(sqsEvent(records), lambdaContext);
    return new Set(response?.batchItemFailures.map((failure) => failure.itemIdentifier));
  } catch {
    return new Set(records.map((record) => record.messageId)); // a thrown error fails the whole batch
  }
}

function countDuplicates(published: CardUpdated[]): number {
  return published.length - new Set(published.map((event) => `${event.cardId}@${event.revision}`)).size;
}

function countStale(writes: Array<{ cardId: string; revision: number }>): number {
  const newest = new Map<string, number>();
  let stale = 0;
  for (const { cardId, revision } of writes) {
    if (revision < (newest.get(cardId) ?? 0)) stale++;
    else newest.set(cardId, revision);
  }
  return stale;
}

export async function runReplay(seed: number) {
  const scenario = buildScenario(seed);
  return {
    scenario,
    naive: await runConsumer(naive, scenario),
    hardened: await runConsumer(hardened, scenario),
  };
}
