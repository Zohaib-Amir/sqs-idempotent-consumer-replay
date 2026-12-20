import type { Context, SQSEvent, SQSRecord } from 'aws-lambda';
import { FUNCTION_TIMEOUT_SECONDS } from '../src/config.js';

// Builders for the SQS events Lambda would pass in. Used by the replay and the tests.

export function sqsRecord(messageId: string, body: string, receiveCount = 1): SQSRecord {
  return {
    messageId,
    receiptHandle: `${messageId}/receive-${receiveCount}`,
    body,
    attributes: {
      ApproximateReceiveCount: String(receiveCount),
      SentTimestamp: '0',
      SenderId: 'simulated',
      ApproximateFirstReceiveTimestamp: '0',
    },
    messageAttributes: {},
    md5OfBody: '',
    eventSource: 'aws:sqs',
    eventSourceARN: 'arn:aws:sqs:us-east-1:000000000000:simulated-card-revisions',
    awsRegion: 'us-east-1',
  };
}

export function sqsEvent(records: SQSRecord[]): SQSEvent {
  return { Records: records };
}

export const lambdaContext: Context = {
  callbackWaitsForEmptyEventLoop: false,
  functionName: 'card-revision-consumer',
  functionVersion: '$LATEST',
  invokedFunctionArn: 'arn:aws:lambda:us-east-1:000000000000:function:card-revision-consumer',
  memoryLimitInMB: '512',
  awsRequestId: 'simulated-request',
  logGroupName: '/aws/lambda/card-revision-consumer',
  logStreamName: 'simulated',
  getRemainingTimeInMillis: () => FUNCTION_TIMEOUT_SECONDS * 1000,
  done: () => undefined,
  fail: () => undefined,
  succeed: () => undefined,
};
