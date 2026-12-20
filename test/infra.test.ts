import { describe, expect, it } from '@jest/globals';
import { App } from 'aws-cdk-lib';
import { Match, Template } from 'aws-cdk-lib/assertions';
import { CardRevisionConsumerStack } from '../infra/stack.js';
import {
  BATCH_SIZE,
  IDEMPOTENCY_EXPIRY_SECONDS,
  MAX_RECEIVE_COUNT,
  QUEUE_RETENTION_SECONDS,
} from '../src/config.js';

// Synthesizes the stack without bundling the function, so no esbuild, Docker or AWS account is needed.
const app = new App({ context: { 'aws:cdk:bundling-stacks': [] } });
const template = Template.fromStack(new CardRevisionConsumerStack(app, 'Test'));

describe('CardRevisionConsumerStack', () => {
  it('maps the queue to the function with ReportBatchItemFailures', () => {
    template.hasResourceProperties('AWS::Lambda::EventSourceMapping', {
      BatchSize: BATCH_SIZE,
      FunctionResponseTypes: ['ReportBatchItemFailures'],
    });
  });

  it('gives the source queue a DLQ with maxReceiveCount set', () => {
    template.hasResourceProperties('AWS::SQS::Queue', {
      RedrivePolicy: { deadLetterTargetArn: Match.anyValue(), maxReceiveCount: MAX_RECEIVE_COUNT },
    });
  });

  it('keeps idempotency records at least as long as a message can stay in the queue', () => {
    template.hasResourceProperties('AWS::SQS::Queue', {
      RedrivePolicy: Match.anyValue(),
      MessageRetentionPeriod: QUEUE_RETENTION_SECONDS,
    });
    expect(IDEMPOTENCY_EXPIRY_SECONDS).toBeGreaterThanOrEqual(QUEUE_RETENTION_SECONDS);
  });
});
