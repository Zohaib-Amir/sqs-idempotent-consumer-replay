import { Inject, Injectable } from '@nestjs/common';

/** One revision of a card. Each revision is a full snapshot, so only the newest one matters. */
export interface CardRevision {
  cardId: string;
  revision: number;
  fields: Record<string, unknown>;
}

/** The event published after a revision is stored. Publishing it twice is a duplicate side effect. */
export interface CardUpdated {
  cardId: string;
  revision: number;
  messageId: string;
}

export class InvalidRevisionError extends Error {}

export function parseRevision(body: string): CardRevision {
  const value = JSON.parse(body) as Partial<CardRevision>;
  const valid =
    typeof value.cardId === 'string' &&
    Number.isInteger(value.revision) &&
    (value.revision as number) > 0 &&
    typeof value.fields === 'object' &&
    value.fields !== null;
  if (!valid) throw new InvalidRevisionError(`Not a card revision: ${body.slice(0, 80)}`);
  return value as CardRevision;
}

/** In-memory stand-in for a cards table. */
@Injectable()
export class CardStore {
  readonly #cards = new Map<string, CardRevision>();
  /** Every write that changed the table, in order, so the replay can count stale ones. */
  readonly writes: Array<Pick<CardRevision, 'cardId' | 'revision'>> = [];

  get(cardId: string): CardRevision | undefined {
    return this.#cards.get(cardId);
  }

  /** Blind write: the last message to arrive wins, whatever its revision. */
  put(card: CardRevision): void {
    this.#cards.set(card.cardId, card);
    this.writes.push({ cardId: card.cardId, revision: card.revision });
  }

  /**
   * Conditional write, like a DynamoDB PutItem with
   * `attribute_not_exists(cardId) OR revision <= :revision`.
   * An older revision is refused. An equal one is accepted so that a retry whose publish
   * failed can finish; makeIdempotent is what stops a completed revision running again.
   */
  putIfNotOlder(card: CardRevision): boolean {
    const current = this.#cards.get(card.cardId);
    if (current && current.revision > card.revision) return false;
    this.put(card);
    return true;
  }
}

/** In-memory stand-in for an event bus. */
@Injectable()
export class EventPublisher {
  readonly published: CardUpdated[] = [];
  /** Simulation hook: the replay and tests set it to make a publish fail like a throttled call. */
  failWhen?: (event: CardUpdated) => boolean;

  async publish(event: CardUpdated): Promise<void> {
    if (this.failWhen?.(event)) {
      throw new Error(`Simulated transient failure publishing ${event.cardId}@${event.revision}`);
    }
    this.published.push(event);
  }
}

@Injectable()
export class CardRevisionService {
  // Explicit tokens, because tsx and esbuild do not emit decorator metadata.
  constructor(
    @Inject(CardStore) private readonly store: CardStore,
    @Inject(EventPublisher) private readonly events: EventPublisher,
  ) {}

  async apply(card: CardRevision, messageId: string): Promise<'applied' | 'stale'> {
    if (!this.store.putIfNotOlder(card)) return 'stale';
    await this.events.publish({ cardId: card.cardId, revision: card.revision, messageId });
    return 'applied';
  }
}
