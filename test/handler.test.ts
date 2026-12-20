import { beforeEach, describe, expect, it, jest } from '@jest/globals';
import type { SQSRecord } from 'aws-lambda';
import { NestFactory } from '@nestjs/core';
import { lambdaContext, sqsEvent, sqsRecord } from '../replay/sqs.js';
import { CardStore, EventPublisher } from '../src/cards.js';
import * as hardened from '../src/handler.js';
import * as naive from '../src/naive-handler.js';

// All card data below is simulated.
const revision = (cardId: string, n: number) =>
  JSON.stringify({ cardId, revision: n, fields: { title: `Simulated ${cardId}` } });

async function dependencies(consumer: typeof hardened | typeof naive) {
  const { app } = await consumer.getContext();
  return { store: app.get(CardStore), events: app.get(EventPublisher) };
}

describe('hardened handler', () => {
  beforeEach(() => hardened.resetContext());
  const send = (...records: SQSRecord[]) => hardened.handler(sqsEvent(records), lambdaContext);

  it('applies a duplicate delivery once', async () => {
    const body = revision('card-a', 1);
    await send(sqsRecord('m-1', body));
    await send(sqsRecord('m-1', body, 2)); // SQS delivers the same message again
    await send(sqsRecord('m-2', body)); // the producer resends it under a new messageId
    const { events } = await dependencies(hardened);
    expect(events.published).toEqual([{ cardId: 'card-a', revision: 1, messageId: 'm-1' }]);
  });

  it('ignores revision 3 when it arrives after revision 4', async () => {
    await send(sqsRecord('m-4', revision('card-b', 4)));
    const response = await send(sqsRecord('m-3', revision('card-b', 3)));
    const { store, events } = await dependencies(hardened);
    expect(response.batchItemFailures).toEqual([]);
    expect(store.get('card-b')?.revision).toBe(4);
    expect(events.published.map((event) => event.revision)).toEqual([4]);
  });

  it('returns only the failing record in batchItemFailures', async () => {
    const response = await send(
      sqsRecord('ok-1', revision('card-c', 1)),
      sqsRecord('poison', '{"cardId":"card-c","revision":'),
      sqsRecord('ok-2', revision('card-d', 1)),
    );
    expect(response).toEqual({ batchItemFailures: [{ itemIdentifier: 'poison' }] });
    const { events } = await dependencies(hardened);
    expect(events.published.map((event) => event.messageId)).toEqual(['ok-1', 'ok-2']);
  });

  it('retries a record whose publish failed and publishes it once', async () => {
    const { events } = await dependencies(hardened);
    events.failWhen = (event) => event.messageId === 'm-5';
    const first = await send(sqsRecord('m-5', revision('card-e', 1)), sqsRecord('m-6', revision('card-f', 1)));
    expect(first).toEqual({ batchItemFailures: [{ itemIdentifier: 'm-5' }] });
    events.failWhen = undefined;
    expect(await send(sqsRecord('m-5', revision('card-e', 1), 2))).toEqual({ batchItemFailures: [] });
    expect(events.published.map((event) => event.messageId)).toEqual(['m-6', 'm-5']);
  });

  it('bootstraps the Nest context once across two invocations', async () => {
    const create = jest.spyOn(NestFactory, 'createApplicationContext');
    await send(sqsRecord('m-6', revision('card-f', 1)));
    await send(sqsRecord('m-7', revision('card-f', 2)));
    expect(create).toHaveBeenCalledTimes(1);
    create.mockRestore();
  });
});

describe('naive handler, for comparison', () => {
  beforeEach(() => naive.resetContext());

  it('publishes a redelivered message twice and lets revision 3 overwrite revision 4', async () => {
    await naive.handler(sqsEvent([sqsRecord('m-1', revision('card-a', 4))]));
    await naive.handler(sqsEvent([sqsRecord('m-1', revision('card-a', 4), 2)]));
    await naive.handler(sqsEvent([sqsRecord('m-2', revision('card-a', 3))]));
    const { store, events } = await dependencies(naive);
    expect(events.published.map((event) => event.revision)).toEqual([4, 4, 3]);
    expect(store.get('card-a')?.revision).toBe(3);
  });
});
