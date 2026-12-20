import {
  BATCH_SIZE,
  IDEMPOTENCY_EXPIRY_SECONDS,
  MAX_RECEIVE_COUNT,
  QUEUE_RETENTION_SECONDS,
  VISIBILITY_TIMEOUT_SECONDS,
} from '../src/config.js';
import { CARDS, MESSAGES, RATES, runReplay, type Outcome } from './simulate.js';

// Usage: npm run replay [-- <seed>]
const arg = process.argv[2] ?? '42';
const seed = Number(arg);
if (!Number.isInteger(seed)) {
  console.error(`The seed must be an integer, got "${arg}"`);
  process.exit(1);
}

const { scenario, naive, hardened } = await runReplay(seed);
const { duplicates, resends, outOfOrder } = scenario.injected;

console.log(`Replay of ${MESSAGES} simulated card-revision messages over ${CARDS} simulated cards, seed ${seed}.`);
console.log('All data is simulated.\n');
console.log('Injected into the delivery stream:');
console.log(`  ${duplicates} duplicate deliveries by SQS (same messageId)`);
console.log(`  ${resends} resends by the producer (new messageId, same revision)`);
console.log(`  ${outOfOrder} deliveries after a newer revision of the same card`);
console.log(`  1 poison message (${scenario.poisonId}, truncated JSON)`);
console.log(`  transient publish failures on ${RATES.transient * 100}% of attempts`);
console.log(
  `Queue: batch size ${BATCH_SIZE}, maxReceiveCount ${MAX_RECEIVE_COUNT}, ` +
    `visibility timeout ${VISIBILITY_TIMEOUT_SECONDS}s, retention ${QUEUE_RETENTION_SECONDS}s, ` +
    `idempotency expiry ${IDEMPOTENCY_EXPIRY_SECONDS}s.\n`,
);

const rows: Array<[string, keyof Outcome]> = [
  ['deliveries', 'deliveries'],
  ['duplicate side effects', 'duplicateSideEffects'],
  ['stale revisions applied', 'staleApplied'],
  ['cards left on an older revision', 'cardsBehind'],
  ['good messages redelivered by a failed batch', 'goodRedelivered'],
  ['messages left for the DLQ', 'dlq'],
];
const width = Math.max(...rows.map(([label]) => label.length));
console.log(`${''.padEnd(width)}  ${'naive'.padStart(8)}  ${'hardened'.padStart(8)}`);
for (const [label, key] of rows) {
  console.log(`${label.padEnd(width)}  ${String(naive[key]).padStart(8)}  ${String(hardened[key]).padStart(8)}`);
}
