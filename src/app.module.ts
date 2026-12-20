import { BasePersistenceLayer } from '@aws-lambda-powertools/idempotency/persistence';
import { Module } from '@nestjs/common';
import { CardRevisionService, CardStore, EventPublisher } from './cards.js';
import { InMemoryPersistenceLayer } from './memory-persistence.js';

// Every provider here is an in-memory stand-in so the consumer runs without AWS. In a
// deployment, CardStore and EventPublisher would wrap real services, and the idempotency
// store would be DynamoDBPersistenceLayer or CachePersistenceLayer.
@Module({
  providers: [
    CardStore,
    EventPublisher,
    CardRevisionService,
    { provide: BasePersistenceLayer, useClass: InMemoryPersistenceLayer },
  ],
})
export class AppModule {}
