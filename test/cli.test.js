import test from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const cliPath = path.join(root, 'src', 'cli.js');

test('CLI emits JSON for the partial-retry example', () => {
  const result = spawnSync(process.execPath, [cliPath, path.join(root, 'examples', 'partial-retry.json')], {
    encoding: 'utf8'
  });

  assert.equal(result.status, 0, result.stderr);
  const report = JSON.parse(result.stdout);
  assert.equal(report.simulated, true);
  assert.equal(report.duplicateMessages.length, 2);
  assert.deepEqual(report.missingSequences.map(missing => missing.sequence), [102]);
  assert.ok(report.recoveryActions.some(action => action.code === 'RESEND_MISSING_SEQUENCES'));
});

test('CLI emits readable text for the epoch-switch example', () => {
  const result = spawnSync(
    process.execPath,
    [cliPath, path.join(root, 'examples', 'epoch-switch.json'), '--format', 'text'],
    { encoding: 'utf8' }
  );

  assert.equal(result.status, 0, result.stderr);
  assert.match(result.stdout, /Batch sequence validation \(SIMULATED broker states\)/);
  assert.match(result.stdout, /Epoch changes:/);
  assert.match(result.stdout, /2 -> 3/);
  assert.match(result.stdout, /REINITIALIZE_PRODUCER_EPOCH/);
  assert.match(result.stdout, /All broker states are simulated/);
});

test('CLI reads a scenario from stdin', () => {
  const scenario = {
    producer: 'stdin-producer',
    epoch: 0,
    baseSequence: 0,
    records: [{ id: 'stdin-message' }],
    brokerResponse: { ok: true, acceptedSequences: [0] },
    dedupWindow: { capacity: 4 }
  };

  const result = spawnSync(process.execPath, [cliPath], {
    input: JSON.stringify(scenario),
    encoding: 'utf8'
  });

  assert.equal(result.status, 0, result.stderr);
  const report = JSON.parse(result.stdout);
  assert.equal(report.summary.committedMessageCount, 1);
  assert.deepEqual(report.missingSequences, []);
});
