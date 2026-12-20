import {
  IdempotencyItemAlreadyExistsError,
  IdempotencyItemNotFoundError,
  IdempotencyRecordStatus,
} from '@aws-lambda-powertools/idempotency';
import { BasePersistenceLayer, IdempotencyRecord } from '@aws-lambda-powertools/idempotency/persistence';

/**
 * Idempotency records in a Map, so the consumer runs locally without AWS.
 *
 * It follows the same put rule as DynamoDBPersistenceLayer, but records live in one process
 * and vanish on a cold start or a second concurrent instance. Use DynamoDBPersistenceLayer
 * or CachePersistenceLayer in a deployment.
 */
export class InMemoryPersistenceLayer extends BasePersistenceLayer {
  readonly #records = new Map<string, IdempotencyRecord>();

  protected async _getRecord(idempotencyKey: string): Promise<IdempotencyRecord> {
    const record = this.#records.get(idempotencyKey);
    if (!record) throw new IdempotencyItemNotFoundError(`No record for ${idempotencyKey}`);
    return record;
  }

  // Write only if the key is absent, expired, or held by an in-progress record whose
  // Lambda deadline has passed. Otherwise hand the existing record back to Powertools.
  protected async _putRecord(record: IdempotencyRecord): Promise<void> {
    const existing = this.#records.get(record.idempotencyKey);
    const free =
      !existing ||
      existing.isExpired() ||
      (existing.getStatus() === IdempotencyRecordStatus.INPROGRESS &&
        (existing.inProgressExpiryTimestamp ?? Number.POSITIVE_INFINITY) < Date.now());
    if (!free) {
      throw new IdempotencyItemAlreadyExistsError(
        `Record already exists for ${record.idempotencyKey}`,
        existing,
      );
    }
    this.#records.set(record.idempotencyKey, record);
  }

  protected async _updateRecord(record: IdempotencyRecord): Promise<void> {
    this.#records.set(record.idempotencyKey, record);
  }

  protected async _deleteRecord(record: IdempotencyRecord): Promise<void> {
    this.#records.delete(record.idempotencyKey);
  }
}
