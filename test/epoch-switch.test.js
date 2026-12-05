import test from 'node:test';
import assert from 'node:assert/strict';
import { validateBatchScenario } from '../src/index.js';

const records = [
  { id: 'order-100', value: 'create order' },
  { id: 'order-101', value: 'reserve inventory' },
  { id: 'order-102', value: 'schedule delivery' }
];

test('epoch switch namespaces sequences and recovers through the new epoch', () => {
  const report = validateBatchScenario({
    producer: 'producer-epoch-switch',
    epoch: 2,
    baseSequence: 50,
    records,
    brokerResponse: {
      ok: false,
      status: 'partial',
      acceptedSequences: [50, 51],
      error: { code: 'SIMULATED_WRITE_TIMEOUT', retryable: true }
    },
    retry: {
      attempt: 2,
      reason: 'Producer reinitialized with a new broker epoch.',
      epoch: 3,
      baseSequence: 0,
      records,
      brokerResponse: {
        ok: true,
        status: 'success',
        acceptedSequences: [0, 1, 2]
      }
    },
    dedupWindow: { capacity: 32 }
  });

  assert.equal(report.epochChanges.length, 1);
  assert.deepEqual(report.epochChanges[0], {
    fromEpoch: 2,
    toEpoch: 3,
    direction: 'advanced',
    attemptNumber: 2,
    attemptName: 'retry-1',
    reason: 'Producer reinitialized with a new broker epoch.'
  });

  assert.equal(report.duplicateMessages.length, 0);
  assert.deepEqual(report.messages.map(message => message.finalStatus), [
    'committed',
    'committed',
    'committed'
  ]);
  assert.equal(report.messages[0].canonicalCommit.epoch, 2);
  assert.equal(report.messages[1].canonicalCommit.epoch, 2);
  assert.equal(report.messages[2].canonicalCommit.epoch, 3);
  assert.equal(report.messages[2].canonicalCommit.sequence, 2);

  assert.deepEqual(
    report.missingSequences.map(missing => [missing.epoch, missing.sequence, missing.supersededByEpochTransition]),
    [[2, 52, true]]
  );
  assert.ok(report.recoveryActions.some(action => action.code === 'REINITIALIZE_PRODUCER_EPOCH'));
  assert.ok(report.recoveryActions.some(action => action.code === 'RECONCILE_SUPERSEDED_EPOCH_GAPS'));
});

test('a retry with a regressed epoch is fenced before sequence deduplication', () => {
  const report = validateBatchScenario({
    producer: 'producer-stale-epoch',
    epoch: 3,
    baseSequence: 0,
    records: [
      { id: 'message-a' },
      { id: 'message-b' }
    ],
    brokerResponse: {
      ok: true,
      status: 'success',
      acceptedSequences: [0, 1]
    },
    retry: {
      attempt: 2,
      epoch: 2,
      baseSequence: 0,
      records: [
        { id: 'message-a' },
        { id: 'message-b' }
      ],
      brokerResponse: {
        ok: false,
        error: {
          code: 'INVALID_PRODUCER_EPOCH',
          message: 'Broker current epoch is 3.',
          epoch: 3
        }
      }
    },
    dedupWindow: { capacity: 8 }
  });

  assert.equal(report.epochChanges[0].direction, 'regressed');
  assert.equal(report.attempts[1].epochFenced, true);
  assert.ok(report.attempts[1].records.every(result => result.effectiveStatus === 'epoch_fenced'));
  assert.equal(report.duplicateMessages.length, 0);
  assert.ok(report.issues.some(issue => issue.code === 'STALE_EPOCH_REQUEST'));
  assert.ok(report.recoveryActions.some(action => action.code === 'REINITIALIZE_PRODUCER_EPOCH'));
  assert.deepEqual(report.messages.map(message => message.finalStatus), ['committed', 'committed']);
});

test('same numeric sequence in a new epoch is not treated as the same idempotency key', () => {
  const report = validateBatchScenario({
    producer: 'producer-epoch-key',
    epoch: 1,
    baseSequence: 0,
    records: [{ value: 'first epoch record' }, { value: 'second epoch record' }],
    brokerResponse: { acceptedSequences: [0] },
    retry: {
      epoch: 2,
      baseSequence: 0,
      records: [{ value: 'first epoch record' }, { value: 'second epoch record' }],
      brokerResponse: { ok: true, acceptedSequences: [0, 1] }
    },
    dedupWindow: { capacity: 8 }
  });

  assert.equal(report.duplicateMessages.length, 0);
  assert.equal(report.epochChanges[0].fromEpoch, 1);
  assert.equal(report.epochChanges[0].toEpoch, 2);
  assert.deepEqual(report.messages.map(message => message.finalStatus), ['committed', 'committed']);
  assert.equal(report.messages[0].commits.length, 2);
});
