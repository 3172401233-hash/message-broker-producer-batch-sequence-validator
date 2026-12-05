import test from 'node:test';
import assert from 'node:assert/strict';
import { DedupWindow } from '../src/dedup-window.js';
import { validateBatchScenario } from '../src/index.js';

test('dedup window enforces per producer-epoch capacity', () => {
  const window = new DedupWindow({ capacity: 2 });
  window.remember({ producer: 'p', epoch: 1, sequence: 1 });
  window.remember({ producer: 'p', epoch: 1, sequence: 2 });
  window.remember({ producer: 'p', epoch: 1, sequence: 3 });

  assert.equal(window.has('p', 1, 1), false);
  assert.equal(window.has('p', 1, 2), true);
  assert.equal(window.has('p', 1, 3), true);
  assert.equal(window.snapshot().size, 2);
  assert.ok(window.snapshot().evictions.some(event => event.reason === 'capacity' && event.sequence === 1));
});

test('dedup window expires entries by TTL', () => {
  let now = 0;
  const window = new DedupWindow({ ttlMs: 10, now: () => now });
  window.remember({ producer: 'p', epoch: 1, sequence: 1 });

  assert.equal(window.has('p', 1, 1), true);
  now = 11;
  assert.equal(window.has('p', 1, 1), false);
  assert.ok(window.snapshot().evictions.some(event => event.reason === 'ttl'));
});

test('repeated sequence outside a small window still creates a duplicate finding and recovery hint', () => {
  const report = validateBatchScenario({
    producer: 'producer-small-window',
    epoch: 7,
    baseSequence: 100,
    records: [{ id: 'm1' }, { id: 'm2' }, { id: 'm3' }],
    brokerResponse: {
      ok: false,
      acceptedSequences: [100, 101],
      error: { code: 'PARTIAL', retryable: true }
    },
    retry: {
      epoch: 7,
      baseSequence: 100,
      records: [{ id: 'm1' }, { id: 'm2' }, { id: 'm3' }],
      brokerResponse: { ok: true, acceptedSequences: [100, 101, 102] }
    },
    dedupWindow: { capacity: 1 }
  });

  assert.deepEqual(report.duplicateMessages.map(event => [event.sequence, event.inDedupWindow]), [
    [100, false],
    [101, true]
  ]);
  assert.ok(report.recoveryActions.some(action => action.code === 'EXTEND_DEDUP_WINDOW_OR_PERSIST_LEDGER'));
  assert.deepEqual(report.missingSequences, []);
});

test('seeded dedup-window entries are treated as canonical commits', () => {
  const report = validateBatchScenario({
    producer: 'producer-seeded-window',
    epoch: 1,
    baseSequence: 1,
    records: [{ id: 'new-client-message' }],
    brokerResponse: { acceptedSequences: [1] },
    dedupWindow: {
      capacity: 8,
      entries: [
        { producer: 'producer-seeded-window', epoch: 1, sequence: 1, messageId: 'already-committed-message' }
      ]
    }
  });

  assert.equal(report.duplicateMessages.length, 1);
  assert.equal(report.duplicateMessages[0].kind, 'dedup_window_seed');
  assert.equal(report.messages[0].finalStatus, 'committed');
  assert.equal(report.messages[0].canonicalCommit.messageId, 'already-committed-message');
  assert.deepEqual(report.missingSequences, []);
});
