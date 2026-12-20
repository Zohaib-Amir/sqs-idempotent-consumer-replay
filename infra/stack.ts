import { fileURLToPath } from 'node:url';
import { Duration, Stack, type StackProps } from 'aws-cdk-lib';
import { Runtime } from 'aws-cdk-lib/aws-lambda';
import { SqsEventSource } from 'aws-cdk-lib/aws-lambda-event-sources';
import { NodejsFunction, OutputFormat } from 'aws-cdk-lib/aws-lambda-nodejs';
import { Queue } from 'aws-cdk-lib/aws-sqs';
import type { Construct } from 'constructs';
import {
  BATCH_SIZE,
  FUNCTION_TIMEOUT_SECONDS,
  MAX_RECEIVE_COUNT,
  QUEUE_RETENTION_SECONDS,
  VISIBILITY_TIMEOUT_SECONDS,
} from '../src/config.js';

/** The queue, its DLQ and the consumer function, wired for partial batch responses. */
export class CardRevisionConsumerStack extends Stack {
  constructor(scope: Construct, id: string, props?: StackProps) {
    super(scope, id, props);

    const deadLetterQueue = new Queue(this, 'CardRevisionsDlq', { retentionPeriod: Duration.days(14) });
    const queue = new Queue(this, 'CardRevisions', {
      visibilityTimeout: Duration.seconds(VISIBILITY_TIMEOUT_SECONDS),
      retentionPeriod: Duration.seconds(QUEUE_RETENTION_SECONDS),
      deadLetterQueue: { queue: deadLetterQueue, maxReceiveCount: MAX_RECEIVE_COUNT },
    });

    const consumer = new NodejsFunction(this, 'Consumer', {
      entry: fileURLToPath(new URL('../src/handler.ts', import.meta.url)),
      handler: 'handler',
      runtime: Runtime.NODEJS_22_X,
      timeout: Duration.seconds(FUNCTION_TIMEOUT_SECONDS),
      bundling: {
        format: OutputFormat.ESM,
        // Nest loads these optional packages only when an app uses them.
        externalModules: [
          '@nestjs/microservices',
          '@nestjs/platform-express',
          '@nestjs/websockets',
          'class-transformer',
          'class-validator',
        ],
      },
    });

    // Without reportBatchItemFailures, Lambda ignores batchItemFailures and retries the whole batch.
    consumer.addEventSource(new SqsEventSource(queue, { batchSize: BATCH_SIZE, reportBatchItemFailures: true }));
  }
}
