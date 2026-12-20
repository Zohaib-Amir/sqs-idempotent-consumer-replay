# sqs-idempotent-consumer-replay

A NestJS Lambda SQS consumer that stays correct under at-least-once delivery, and a seeded replay comparing it with a naive one. All messages are simulated card revisions.

`src/handler.ts` caches the Nest context, uses Powertools `processPartialResponse` and wraps each record in `makeIdempotent`; a conditional write ignores stale revisions.

```sh
npm ci && npm run replay   # other seed: npm run replay -- 7
npm test
npm run test:infra         # CDK assertions
```

Replay output, seed 42 (simulated):

```
                                                naive  hardened
deliveries                                        774       542
duplicate side effects                            126         0
stale revisions applied                           246         0
cards left on an older revision                    23         0
good messages redelivered by a failed batch       233         0
messages left for the DLQ                          10         1
```

The naive consumer fails whole batches, so retries republish events, rewrite old revisions and push the poison message's batch-mates into the DLQ.

Check: in `src/handler.ts`, replace `makeIdempotent(processRecord, { persistenceStore, config: idempotencyConfig })` with `processRecord`. `npm test` then fails "applies a duplicate delivery once".

## Choices

- **Key:** `cardId` + `revision` from the body. A redelivery keeps its `messageId`; a producer resend gets a new one.
- **Expiry vs. redrive window:** retries end after about 5 receives × 180s, but a duplicate can arrive until the 86400s retention ends, so expiry is 86400s (default 3600s). Failed attempts leave no record, so DLQ redrives reprocess them.
- **Standard vs. FIFO:** FIFO grouped by `cardId` keeps order but deduplicates only briefly and still retries, so both guards stay; with them, standard suffices.

## Rough edges

- Stores are in-memory. Deploy with `DynamoDBPersistenceLayer` or `CachePersistenceLayer`; the in-memory one is per-instance.
- The replay has one consumer and no timing; the stack is tested, not deployed.
- Next: a transactional outbox, so a resend after expiry cannot publish twice.
