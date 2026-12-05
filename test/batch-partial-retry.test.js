import test from 'node:test';
import assert from 'node:assert/strict';
import { validateBatchScenario } from '../src/index.js';

const records = [
  { id: 'order-001', value: 'create order' },
  { id: 'order-002', value: 'pay order' },
  { id: 'order-003', value: 'ship order' }
];

function partialRetryScenario() {
  return {
    producer: 'producer-orders-01',
    epoch: 4,
    baseSequence: 100,
    records,
    brokerResponse: {
      ok: false,
      status: 'partial',
      acceptedSequences: [100, 101],
      error: {
        code: 'BATCH_PARTIAL_ACCEPT',
        message: 'Simulated prefix accepted before sequence 102 failed.',
        retryable: true
      }
    },
    retry: {
      attempt: 2,
      reason: 'Client retried the whole batch.',
      epoch: 4,
      baseSequence: 100,
      records,
      brokerResponse: {
        ok: false,
        status: 'partial',
        acceptedSequences: [100, 101],
        results: [
          { sequence: 100, accepted: true, offset: 500 },
          { sequence: 101, accepted: true, offset: 501 },
          {
            sequence: 102,
            accepted: false,
            error: { code: 'SIMULATED_WRITE_TIMEOUT', message: 'timeout', retryable: true }
          }
        ],
        error: {
          code: 'SIMULATED_WRITE_TIMEOUT',
          message: 'Sequence 102 timed out.',
          retryable: true
        }
      }
    },
    dedupWindow: { capacity: 32, ttlMs: 60000 }
  };
}

test('partial acceptance plus whole-batch retry produces duplicates and one missing sequence', () => {
  const report = validateBatchScenario(partialRetryScenario());

  assert.equal(report.simulated, true);
  assert.equal(report.summary.recordCount, 3);
  assert.deepEqual(report.messages.map(message => message.finalStatus), [
    'committed',
    'committed',
    'missing'
  ]);

  assert.deepEqual(
    report.duplicateMessages.map(event => [event.epoch, event.sequence]),
    [[4, 100], [4, 101]]
  );
  assert.ok(report.duplicateMessages.every(event => event.kind === 'retry_sequence'));
  assert.ok(report.duplicateMessages.every(event => event.duplicateWrite === true));
  assert.ok(report.duplicateMessages.every(event => event.inDedupWindow === true));

  assert.deepEqual(report.missingSequences.map(missing => missing.sequence), [102]);
  assert.equal(report.missingSequences[0].epoch, 4);
  assert.equal(report.missingSequences[0].messageId, 'order-003');
  assert.equal(report.missingSequences[0].supersededByEpochTransition, false);

  assert.equal(report.messages[0].attemptResults[0].effectiveStatus, 'committed');
  assert.equal(report.messages[0].attemptResults[1].effectiveStatus, 'duplicate');
  assert.equal(report.messages[2].attemptResults[0].effectiveStatus, 'missing');
  assert.equal(report.messages[2].attemptResults[1].effectiveStatus, 'rejected');

  assert.deepEqual(report.attempts[0].counts, {
    committed: 2,
    duplicate: 0,
    duplicateSequence: 0,
    redundantRejected: 0,
    missing: 1,
    rejected: 0,
    epochFenced: 0,
    unknown: 0
  });
  assert.deepEqual(report.attempts[1].counts, {
    committed: 0,
    duplicate: 2,
    duplicateSequence: 0,
    redundantRejected: 0,
    missing: 0,
    rejected: 1,
    epochFenced: 0,
    unknown: 0
  });

  assert.ok(report.recoveryActions.some(action => action.code === 'DEDUP_BY_PRODUCER_EPOCH_SEQUENCE'));
  const resend = report.recoveryActions.find(action => action.code === 'RESEND_MISSING_SEQUENCES');
  assert.ok(resend);
  assert.equal(resend.suggestedBaseSequence, 102);
  assert.deepEqual(resend.targets, ['producer-orders-01:4:102']);
});

test('successful retry commits the suffix while prefix retries are classified duplicates', () => {
  const scenario = partialRetryScenario();
  scenario.retry.brokerResponse = {
    ok: true,
    status: 'success',
    acceptedSequences: [100, 101, 102]
  };

  const report = validateBatchScenario(scenario);

  assert.deepEqual(report.messages.map(message => message.finalStatus), [
    'committed',
    'committed',
    'committed'
  ]);
  assert.deepEqual(report.duplicateMessages.map(event => event.sequence), [100, 101]);
  assert.equal(report.messages[2].canonicalCommit.attemptNumber, 2);
  assert.equal(report.summary.committedMessageCount, 3);
  assert.deepEqual(report.missingSequences, []);
  assert.ok(report.recoveryActions.some(action => action.code === 'DEDUP_BY_PRODUCER_EPOCH_SEQUENCE'));
  assert.ok(!report.recoveryActions.some(action => action.code === 'RESEND_MISSING_SEQUENCES'));
});

test('without retry, a partially accepted batch reports the unresolved suffix', () => {
  const scenario = partialRetryScenario();
  delete scenario.retry;

  const report = validateBatchScenario(scenario);

  assert.deepEqual(report.messages.map(message => message.finalStatus), [
    'committed',
    'committed',
    'missing'
  ]);
  assert.equal(report.duplicateMessages.length, 0);
  assert.deepEqual(report.missingSequences.map(missing => missing.sequence), [102]);
  assert.ok(report.recoveryActions.some(action => action.code === 'RESEND_MISSING_SEQUENCES'));
});

test('duplicate sequence values inside one batch are rejected as a sequence-layout issue', () => {
  const report = validateBatchScenario({
    producer: 'producer-duplicate-in-batch',
    epoch: 1,
    baseSequence: 10,
    records: [
      { id: 'same-sequence-a', sequence: 10 },
      { id: 'same-sequence-b', sequence: 10 },
      { id: 'next-sequence', sequence: 11 }
    ],
    brokerResponse: {
      ok: true,
      acceptedSequences: [10, 11]
    },
    dedupWindow: { capacity: 8 }
  });

  assert.equal(report.summary.duplicateSequenceInBatchCount, 1);
  assert.equal(report.messages[0].finalStatus, 'committed');
  assert.equal(report.messages[1].finalStatus, 'invalid_sequence');
  assert.equal(report.messages[2].finalStatus, 'committed');
  assert.equal(report.duplicateMessages[0].kind, 'batch_sequence');
  assert.ok(report.issues.some(issue => issue.code === 'DUPLICATE_SEQUENCE_IN_BATCH'));
  assert.ok(report.recoveryActions.some(action => action.code === 'RESEQUENCE_DUPLICATE_BATCH_RECORDS'));
});
