import { DedupWindow } from './dedup-window.js';
import { normalizeBrokerResponse } from './broker-response.js';
import {
  assignRecordSequences,
  identityKey,
  normalizeEpoch,
  normalizeProducerId,
  normalizeSequence,
  sequenceRange
} from './sequence.js';

export const SIMULATION_NOTICE = 'All broker states are simulated from the supplied input; this validator does not contact a broker.';

function createDedupWindow(options) {
  if (options instanceof DedupWindow) {
    return options;
  }
  if (options === undefined || options === null) {
    return new DedupWindow({ capacity: 1024 });
  }
  if (typeof options === 'number' || Array.isArray(options)) {
    return new DedupWindow(options);
  }
  return new DedupWindow(options);
}

function buildAttempt(source) {
  const epoch = normalizeEpoch(source.epoch ?? 0, `${source.name ?? 'attempt'}.epoch`);
  const baseSequence = normalizeSequence(
    source.baseSequence ?? 0,
    `${source.name ?? 'attempt'}.baseSequence`
  );
  const records = assignRecordSequences(source.records ?? [], baseSequence);
  const brokerResponse = normalizeBrokerResponse(source.brokerResponse ?? null);

  return {
    attemptNumber: source.attemptNumber ?? 1,
    name: source.name ?? 'attempt',
    phase: source.phase ?? 'retry',
    producer: normalizeProducerId(source.producer),
    epoch,
    baseSequence,
    records,
    broker: brokerResponse,
    reason: source.reason ?? null
  };
}

function looksLikeAttempt(value) {
  return value !== null
    && typeof value === 'object'
    && !Array.isArray(value)
    && (
      'brokerResponse' in value
      || 'response' in value
      || 'request' in value
      || 'epoch' in value
      || 'baseSequence' in value
      || 'attempt' in value
      || 'attemptNumber' in value
      || 'name' in value
      || 'reason' in value
    );
}

function normalizeRetryAttempts(retry, input) {
  if (retry === undefined || retry === null || retry === false) {
    return [];
  }

  if (retry === true) {
    return [buildAttempt({
      attemptNumber: 2,
      name: 'retry-1',
      phase: 'retry',
      producer: input.producer,
      epoch: input.epoch,
      baseSequence: input.baseSequence,
      records: input.records,
      brokerResponse: null,
      reason: 'retry requested without a broker response'
    })];
  }

  const sources = [];
  if (Array.isArray(retry)) {
    sources.push(...retry);
  } else if (Array.isArray(retry.attempts)) {
    sources.push(...retry.attempts);
  } else {
    sources.push(retry);
  }

  return sources.map((source, index) => {
    const attemptNumber = Number(source?.attemptNumber ?? source?.attempt ?? index + 2);
    if (looksLikeAttempt(source)) {
      return buildAttempt({
        attemptNumber: Number.isSafeInteger(attemptNumber) && attemptNumber > 0 ? attemptNumber : index + 2,
        name: source.name ?? `retry-${index + 1}`,
        phase: 'retry',
        producer: source.producer ?? input.producer,
        epoch: source.epoch ?? input.epoch,
        baseSequence: source.baseSequence ?? input.baseSequence,
        records: source.records ?? input.records,
        brokerResponse: source.brokerResponse ?? source.response ?? source.acknowledgement ?? null,
        reason: source.reason ?? retry.reason ?? null
      });
    }

    return buildAttempt({
      attemptNumber: index + 2,
      name: `retry-${index + 1}`,
      phase: 'retry',
      producer: input.producer,
      epoch: input.epoch,
      baseSequence: input.baseSequence,
      records: input.records,
      brokerResponse: source,
      reason: typeof retry === 'object' && !Array.isArray(retry) ? retry.reason ?? null : null
    });
  });
}

function findDuplicateGroups(records, producer, epoch) {
  const byKey = new Map();
  records.forEach((record, index) => {
    const key = identityKey(producer, epoch, record.sequence);
    if (!byKey.has(key)) {
      byKey.set(key, []);
    }
    byKey.get(key).push(index);
  });

  return [...byKey.values()]
    .filter(indexes => indexes.length > 1)
    .map(indexes => ({
      sequence: records[indexes[0]].sequence,
      recordIndexes: indexes,
      messageIds: indexes.map(index => records[index].messageId)
    }));
}

function resolveBrokerOutcome(record, broker) {
  const detail = broker.outcomes.get(record.sequence);
  if (detail && typeof detail.accepted === 'boolean') {
    return {
      accepted: detail.accepted,
      status: detail.accepted ? 'accepted' : 'rejected',
      offset: detail.offset ?? null,
      error: detail.error ?? null
    };
  }

  if (broker.acceptedSequences.includes(record.sequence)) {
    return { accepted: true, status: 'accepted', offset: detail?.offset ?? null, error: null };
  }
  if (broker.rejectedSequences.includes(record.sequence)) {
    return { accepted: false, status: 'rejected', offset: detail?.offset ?? null, error: detail?.error ?? broker.error };
  }
  if (broker.acknowledgesAll) {
    return { accepted: true, status: 'accepted', offset: null, error: null };
  }
  if (broker.provided) {
    return { accepted: false, status: 'not_acknowledged', offset: null, error: broker.error };
  }
  return { accepted: false, status: 'unknown', offset: null, error: null };
}

function matchMessage(record, attemptRecordIndex, attempt, messages) {
  if (record.messageId !== null) {
    const byId = messages.find(message => message.messageId === record.messageId);
    if (byId) {
      return byId;
    }
  }

  const sameSequence = messages.filter(message => message.sequence === record.sequence);
  if (sameSequence.length === 1) {
    return sameSequence[0];
  }
  if (sameSequence.length > 1) {
    const sameIndex = sameSequence.find(message => message.recordIndex === attemptRecordIndex);
    if (sameIndex) {
      return sameIndex;
    }
  }

  if (attempt.records.length === messages.length && attemptRecordIndex < messages.length) {
    return messages[attemptRecordIndex];
  }
  return messages[Math.min(attemptRecordIndex, messages.length - 1)] ?? null;
}

function publicCommit(entry) {
  if (!entry) {
    return null;
  }
  return {
    producer: entry.producer,
    epoch: entry.epoch,
    sequence: entry.sequence,
    messageId: entry.messageId ?? null,
    attemptNumber: entry.attemptNumber ?? null,
    attemptName: entry.attemptName ?? null,
    offset: entry.offset ?? null,
    source: entry.source ?? null
  };
}

function addIssue(issues, seen, issue) {
  const dedupeKey = `${issue.code}:${issue.attemptNumber ?? ''}:${(issue.sequences ?? []).join(',')}:${issue.message}`;
  if (seen.has(dedupeKey)) {
    return;
  }
  seen.add(dedupeKey);
  issues.push(issue);
}

function addDuplicateEvent(duplicateMessages, event) {
  duplicateMessages.push({
    id: `duplicate-${duplicateMessages.length + 1}`,
    ...event
  });
}

function processAttempt(attempt, context, options = {}) {
  const { messages, ledger, dedupWindow, duplicateMessages, issues, issueKeys } = context;
  const report = {
    attemptNumber: attempt.attemptNumber,
    name: attempt.name,
    phase: attempt.phase,
    producer: attempt.producer,
    epoch: attempt.epoch,
    baseSequence: attempt.baseSequence,
    reason: attempt.reason,
    brokerStatus: attempt.broker.outcome,
    brokerOk: attempt.broker.ok,
    brokerError: attempt.broker.error,
    brokerEpoch: attempt.broker.brokerEpoch,
    epochFenced: attempt.broker.fenced || options.epochRegressed === true,
    acceptedSequences: [...attempt.broker.acceptedSequences],
    rejectedSequences: [...attempt.broker.rejectedSequences],
    records: [],
    counts: {
      committed: 0,
      duplicate: 0,
      duplicateSequence: 0,
      redundantRejected: 0,
      missing: 0,
      rejected: 0,
      epochFenced: 0,
      unknown: 0
    }
  };

  const duplicateGroups = findDuplicateGroups(attempt.records, attempt.producer, attempt.epoch);
  for (const group of duplicateGroups) {
    addIssue(issues, issueKeys, {
      severity: 'error',
      code: 'DUPLICATE_SEQUENCE_IN_BATCH',
      attemptNumber: attempt.attemptNumber,
      attemptName: attempt.name,
      producer: attempt.producer,
      epoch: attempt.epoch,
      sequences: [group.sequence],
      recordIndexes: group.recordIndexes,
      message: `Sequence ${group.sequence} appears ${group.recordIndexes.length} times in ${attempt.name}.`
    });
  }

  const requestSequences = new Set(attempt.records.map(record => record.sequence));
  for (const sequence of attempt.broker.acceptedSequences) {
    if (!requestSequences.has(sequence)) {
      addIssue(issues, issueKeys, {
        severity: 'warning',
        code: 'UNEXPECTED_ACCEPTED_SEQUENCE',
        attemptNumber: attempt.attemptNumber,
        attemptName: attempt.name,
        producer: attempt.producer,
        epoch: attempt.epoch,
        sequences: [sequence],
        message: `Broker accepted sequence ${sequence} that is not in this attempt's records.`
      });
    }
  }
  for (const sequence of attempt.broker.rejectedSequences) {
    if (!requestSequences.has(sequence)) {
      addIssue(issues, issueKeys, {
        severity: 'warning',
        code: 'UNEXPECTED_REJECTED_SEQUENCE',
        attemptNumber: attempt.attemptNumber,
        attemptName: attempt.name,
        producer: attempt.producer,
        epoch: attempt.epoch,
        sequences: [sequence],
        message: `Broker rejected sequence ${sequence} that is not in this attempt's records.`
      });
    }
  }

  const seenInAttempt = new Set();

  attempt.records.forEach((record, attemptRecordIndex) => {
    const key = identityKey(attempt.producer, attempt.epoch, record.sequence);
    const brokerOutcome = resolveBrokerOutcome(record, attempt.broker);
    const message = matchMessage(record, attemptRecordIndex, attempt, messages);
    const inBatchDuplicate = seenInAttempt.has(key);
    seenInAttempt.add(key);

    const windowEntry = dedupWindow.get(attempt.producer, attempt.epoch, record.sequence);
    const ledgerEntry = ledger.get(key) ?? null;
    let effectiveStatus;
    let duplicateOf = null;

    if (report.epochFenced) {
      effectiveStatus = 'epoch_fenced';
      report.counts.epochFenced += 1;
      addIssue(issues, issueKeys, {
        severity: 'error',
        code: options.epochRegressed ? 'STALE_EPOCH_REQUEST' : 'BROKER_EPOCH_FENCE',
        attemptNumber: attempt.attemptNumber,
        attemptName: attempt.name,
        producer: attempt.producer,
        epoch: attempt.epoch,
        sequences: [record.sequence],
        message: options.epochRegressed
          ? `Attempt ${attempt.name} uses regressed epoch ${attempt.epoch}; a newer epoch was already observed.`
          : `Broker fenced producer epoch ${attempt.epoch} at sequence ${record.sequence}.`
      });
    } else if (inBatchDuplicate) {
      effectiveStatus = 'duplicate_sequence';
      report.counts.duplicateSequence += 1;
      duplicateOf = publicCommit(ledgerEntry);
      addDuplicateEvent(context.duplicateMessages, {
        kind: 'batch_sequence',
        producer: attempt.producer,
        epoch: attempt.epoch,
        sequence: record.sequence,
        messageId: message?.messageId ?? record.messageId,
        recordIndex: record.index,
        attemptNumber: attempt.attemptNumber,
        attemptName: attempt.name,
        brokerAccepted: brokerOutcome.accepted,
        duplicateWrite: brokerOutcome.accepted,
        inDedupWindow: windowEntry !== null,
        firstCommit: duplicateOf
      });
    } else if (ledgerEntry) {
      duplicateOf = publicCommit(ledgerEntry);
      if (brokerOutcome.accepted) {
        effectiveStatus = 'duplicate';
        report.counts.duplicate += 1;
        addDuplicateEvent(context.duplicateMessages, {
          kind: ledgerEntry.source === 'dedup_window_seed' || ledgerEntry.source === 'seed'
            ? 'dedup_window_seed'
            : 'retry_sequence',
          producer: attempt.producer,
          epoch: attempt.epoch,
          sequence: record.sequence,
          messageId: message?.messageId ?? record.messageId,
          recordIndex: record.index,
          attemptNumber: attempt.attemptNumber,
          attemptName: attempt.name,
          brokerAccepted: true,
          duplicateWrite: true,
          inDedupWindow: windowEntry !== null,
          firstCommit: duplicateOf
        });
      } else if (brokerOutcome.status === 'rejected') {
        effectiveStatus = 'redundant_retry_rejected';
        report.counts.redundantRejected += 1;
      } else if (brokerOutcome.status === 'not_acknowledged') {
        effectiveStatus = 'redundant_retry_unacknowledged';
        report.counts.redundantRejected += 1;
      } else {
        effectiveStatus = 'duplicate_retry_unknown';
        report.counts.unknown += 1;
      }

      if (message && !message.canonicalCommit) {
        message.canonicalCommit = duplicateOf;
        message.commits.push(duplicateOf);
        message.finalStatus = 'committed';
        message.committed = true;
      }
      if (effectiveStatus === 'duplicate' && message) {
        message.duplicateCount += 1;
        message.duplicateOccurrences.push({
          sequence: record.sequence,
          attemptNumber: attempt.attemptNumber,
          attemptName: attempt.name,
          inDedupWindow: windowEntry !== null
        });
      }
    } else if (brokerOutcome.accepted) {
      effectiveStatus = 'committed';
      report.counts.committed += 1;
      const commit = {
        key,
        producer: attempt.producer,
        epoch: attempt.epoch,
        sequence: record.sequence,
        messageId: message?.messageId ?? record.messageId,
        recordIndex: record.index,
        attemptNumber: attempt.attemptNumber,
        attemptName: attempt.name,
        offset: brokerOutcome.offset,
        source: 'broker_acceptance'
      };
      ledger.set(key, commit);
      dedupWindow.remember(commit, { source: 'broker_acceptance' });
      const commitView = publicCommit(commit);
      if (message) {
        message.commits.push(commitView);
        if (!message.canonicalCommit) {
          message.canonicalCommit = commitView;
        }
        message.finalStatus = 'committed';
        message.committed = true;
      }
    } else if (brokerOutcome.status === 'rejected') {
      effectiveStatus = 'rejected';
      report.counts.rejected += 1;
      if (message && !message.canonicalCommit && message.finalStatus === 'pending') {
        message.finalStatus = 'rejected';
      }
    } else if (brokerOutcome.status === 'not_acknowledged') {
      effectiveStatus = 'missing';
      report.counts.missing += 1;
      if (message && !message.canonicalCommit && message.finalStatus === 'pending') {
        message.finalStatus = 'missing';
      }
    } else {
      effectiveStatus = 'unknown';
      report.counts.unknown += 1;
      if (message && !message.canonicalCommit && message.finalStatus === 'pending') {
        message.finalStatus = 'unknown';
      }
    }

    const result = {
      recordIndex: record.index,
      messageId: message?.messageId ?? record.messageId ?? `record-${record.index + 1}`,
      matchedMessageIndex: message?.recordIndex ?? null,
      producer: attempt.producer,
      epoch: attempt.epoch,
      sequence: record.sequence,
      brokerAccepted: brokerOutcome.accepted,
      brokerOutcome: brokerOutcome.status,
      effectiveStatus,
      inDedupWindow: windowEntry !== null,
      duplicateOf,
      offset: brokerOutcome.offset,
      error: brokerOutcome.error ?? attempt.broker.error
    };
    report.records.push(result);
    message?.attemptResults.push(result);

    if (message && !message.canonicalCommit) {
      if (effectiveStatus === 'epoch_fenced') {
        message.finalStatus = 'epoch_fenced';
      } else if (effectiveStatus === 'duplicate_sequence') {
        message.finalStatus = 'invalid_sequence';
        if (!message.issueCodes.includes('DUPLICATE_SEQUENCE_IN_BATCH')) {
          message.issueCodes.push('DUPLICATE_SEQUENCE_IN_BATCH');
        }
      }
    }
  });

  return report;
}

function missingReason(result) {
  if (!result) {
    return 'No broker acknowledgement is available for this sequence.';
  }
  if (result.effectiveStatus === 'epoch_fenced') {
    return 'The producer epoch was fenced, so the sequence was not committed.';
  }
  if (result.brokerOutcome === 'rejected') {
    return 'The broker explicitly rejected this sequence.';
  }
  if (result.brokerOutcome === 'not_acknowledged') {
    return 'The broker response partially accepted the batch but did not acknowledge this sequence.';
  }
  return 'The final broker state for this sequence is unknown.';
}

function buildMissingSequences(attempts, ledger, attemptReports) {
  const latestResultByKey = new Map();
  for (const report of attemptReports) {
    for (const result of report.records) {
      latestResultByKey.set(identityKey(result.producer, result.epoch, result.sequence), result);
    }
  }

  const groups = new Map();
  for (const attempt of attempts) {
    const groupKey = JSON.stringify([attempt.producer, attempt.epoch]);
    let group = groups.get(groupKey);
    if (!group) {
      group = { producer: attempt.producer, epoch: attempt.epoch, expected: new Map() };
      groups.set(groupKey, group);
    }

    sequenceRange(attempt.baseSequence, attempt.records.length).forEach((sequence, index) => {
      if (!group.expected.has(sequence)) {
        group.expected.set(sequence, { sequence, recordIndex: index, messageId: attempt.records[index]?.messageId ?? null });
      }
    });

    attempt.records.forEach(record => {
      group.expected.set(record.sequence, {
        sequence: record.sequence,
        recordIndex: record.index,
        messageId: record.messageId
      });
    });
  }

  const latestEpoch = Math.max(...attempts.map(attempt => attempt.epoch));
  const missing = [];
  for (const group of groups.values()) {
    for (const expected of [...group.expected.values()].sort((left, right) => left.sequence - right.sequence)) {
      const key = identityKey(group.producer, group.epoch, expected.sequence);
      if (ledger.has(key)) {
        continue;
      }
      const result = latestResultByKey.get(key) ?? null;
      missing.push({
        producer: group.producer,
        epoch: group.epoch,
        sequence: expected.sequence,
        recordIndex: expected.recordIndex ?? result?.recordIndex ?? null,
        messageId: expected.messageId ?? result?.messageId ?? null,
        lastAttemptNumber: result?.attemptNumber ?? null,
        lastAttemptName: result?.attemptName ?? null,
        brokerOutcome: result?.brokerOutcome ?? 'unknown',
        effectiveStatus: result?.effectiveStatus ?? 'unknown',
        reason: missingReason(result),
        supersededByEpochTransition: group.epoch < latestEpoch
      });
    }
  }

  return missing.sort((left, right) =>
    left.epoch - right.epoch
    || left.sequence - right.sequence
    || left.producer.localeCompare(right.producer)
  );
}

function buildRecoveryActions(context) {
  const { duplicateMessages, missingSequences, epochChanges, attemptReports, issues, dedupWindow } = context;
  const actions = [];

  const fencedResults = attemptReports
    .flatMap(report => report.records)
    .filter(result => result.effectiveStatus === 'epoch_fenced');
  const epochEvents = epochChanges.filter(event => event.direction === 'advanced' || event.direction === 'regressed');

  if (epochEvents.length > 0 || fencedResults.length > 0) {
    const targets = [
      ...epochEvents.map(event => `${event.fromEpoch}->${event.toEpoch}`),
      ...fencedResults.map(result => `${result.producer}:${result.epoch}:${result.sequence}`)
    ];
    actions.push({
      code: 'REINITIALIZE_PRODUCER_EPOCH',
      severity: fencedResults.length > 0 ? 'critical' : 'high',
      title: 'Handle epoch change or producer fencing',
      message: 'Do not continue replaying the old epoch. Refresh producer metadata, obtain the current epoch, and start a new contiguous sequence range for uncommitted logical records.',
      targets: [...new Set(targets)],
      steps: [
        'Stop sending requests with the fenced or regressed epoch.',
        'Reinitialize the producer and use the broker-assigned epoch/base sequence.',
        'Resend only uncommitted records under the new epoch with contiguous sequences.',
        'Keep client message IDs or another application-level idempotency key for cross-epoch reconciliation.'
      ]
    });
  }

  const retryDuplicates = duplicateMessages.filter(event =>
    event.kind === 'retry_sequence' || event.kind === 'dedup_window_seed'
  );
  if (retryDuplicates.length > 0) {
    actions.push({
      code: 'DEDUP_BY_PRODUCER_EPOCH_SEQUENCE',
      severity: 'high',
      title: 'Deduplicate whole-batch retries',
      message: `${retryDuplicates.length} retried sequence occurrence(s) already have a canonical commit. Keep the first acknowledgement and discard or reconcile duplicate writes.`,
      targets: retryDuplicates.map(event => `${event.producer}:${event.epoch}:${event.sequence}`),
      steps: [
        'Use producer ID, epoch, and sequence as the idempotency key.',
        'Acknowledge the first committed offset for each key.',
        'Remove or ignore duplicate broker records created by the naive whole-batch retry.',
        'Prefer resending only the uncommitted suffix instead of the entire batch.'
      ]
    });
  }

  const batchDuplicates = duplicateMessages.filter(event => event.kind === 'batch_sequence');
  if (batchDuplicates.length > 0 || issues.some(issue => issue.code === 'DUPLICATE_SEQUENCE_IN_BATCH')) {
    actions.push({
      code: 'RESEQUENCE_DUPLICATE_BATCH_RECORDS',
      severity: 'high',
      title: 'Fix duplicate sequences inside the batch',
      message: 'A batch must assign unique contiguous sequences. Regenerate sequence numbers from baseSequence plus record index before sending.',
      targets: [...new Set(batchDuplicates.map(event => `${event.producer}:${event.epoch}:${event.sequence}`))],
      steps: [
        'Validate sequence uniqueness and contiguity before broker send.',
        'Assign sequence = baseSequence + record index by default.',
        'Reject or rebuild the malformed batch rather than retrying it unchanged.'
      ]
    });
  }

  const missingGroups = new Map();
  for (const missing of missingSequences) {
    const groupKey = `${missing.producer}\u0000${missing.epoch}`;
    if (!missingGroups.has(groupKey)) {
      missingGroups.set(groupKey, { producer: missing.producer, epoch: missing.epoch, items: [] });
    }
    missingGroups.get(groupKey).items.push(missing);
  }

  for (const group of missingGroups.values()) {
    const sequences = group.items.map(item => item.sequence).sort((left, right) => left - right);
    const allSuperseded = group.items.every(item => item.supersededByEpochTransition);
    if (allSuperseded) {
      actions.push({
        code: 'RECONCILE_SUPERSEDED_EPOCH_GAPS',
        severity: 'medium',
        title: `Reconcile gaps in superseded epoch ${group.epoch}`,
        message: `Epoch ${group.epoch} still has ${sequences.length} uncommitted sequence(s), but a later epoch is available. Reconcile the old session instead of blindly replaying it.`,
        targets: sequences.map(sequence => `${group.producer}:${group.epoch}:${sequence}`),
        steps: [
          'Compare old-epoch broker offsets with the simulated or real commit ledger.',
          'Use the new epoch session for future sends.',
          'Only replay old-epoch sequences if the broker explicitly supports epoch recovery.'
        ]
      });
      continue;
    }

    const contiguous = sequences.every((sequence, index) => sequence === sequences[0] + index);
    actions.push({
      code: 'RESEND_MISSING_SEQUENCES',
      severity: 'high',
      title: `Resend missing sequences for epoch ${group.epoch}`,
      message: `Resend ${sequences.length} uncommitted sequence(s) for producer ${group.producer}, epoch ${group.epoch}.`,
      targets: sequences.map(sequence => `${group.producer}:${group.epoch}:${sequence}`),
      suggestedBaseSequence: contiguous ? sequences[0] : null,
      steps: [
        contiguous
          ? `Resend the contiguous suffix starting at baseSequence ${sequences[0]}.`
          : 'Resend exactly the missing records and preserve their assigned sequences.',
        'Keep the same producer and epoch unless an epoch fence is reported.',
        'Use bounded exponential backoff for retryable broker errors.',
        'Keep the dedup window active until every resend is acknowledged.'
      ]
    });
  }

  const outsideWindow = duplicateMessages.filter(event => !event.inDedupWindow);
  if (outsideWindow.length > 0) {
    actions.push({
      code: 'EXTEND_DEDUP_WINDOW_OR_PERSIST_LEDGER',
      severity: 'medium',
      title: 'Extend deduplication coverage',
      message: `${outsideWindow.length} duplicate occurrence(s) were found outside the retained dedup window. Extend window capacity/TTL or use a persistent producer sequence ledger.`,
      targets: [...new Set(outsideWindow.map(event => `${event.producer}:${event.epoch}:${event.sequence}`))],
      steps: [
        'Size the sequence window to cover the maximum retry span.',
        'Persist committed producer/epoch/sequence keys across restarts when needed.',
        'Reconcile broker offsets before allowing another retry.'
      ]
    });
  }

  const fatalErrors = attemptReports
    .map(report => report.brokerError)
    .filter(error => error?.fatal === true || /FATAL|NON_RETRYABLE|INVALID_/.test(error?.code ?? ''));
  if (fatalErrors.length > 0) {
    actions.push({
      code: 'STOP_ON_FATAL_BROKER_ERROR',
      severity: 'critical',
      title: 'Stop automatic retry on fatal broker error',
      message: 'A simulated broker response reported a fatal or non-retryable error. Inspect broker state and producer fencing before another send.',
      targets: [...new Set(fatalErrors.map(error => error.code))],
      steps: ['Do not repeat the same request blindly.', 'Preserve the failed batch and sequence positions.', 'Escalate to broker/operator reconciliation if needed.']
    });
  }

  if (actions.length === 0) {
    actions.push({
      code: 'BATCH_FULLY_COMMITTED',
      severity: 'info',
      title: 'Batch fully committed',
      message: 'Every expected sequence has one canonical commit and no duplicate or missing sequence was found.',
      targets: [],
      steps: ['Return success to the producer.', 'Close the batch and retain offsets for observability.']
    });
  }

  return actions.map((action, index) => ({ order: index + 1, ...action }));
}

export function validateBatchScenario(input) {
  if (!input || typeof input !== 'object' || Array.isArray(input)) {
    throw new TypeError('scenario input must be an object');
  }

  const producer = normalizeProducerId(input.producer);
  const initialEpoch = normalizeEpoch(input.epoch ?? 0);
  const baseSequence = normalizeSequence(input.baseSequence ?? 0, 'baseSequence');
  const initialRecords = assignRecordSequences(input.records ?? [], baseSequence);
  const dedupWindow = createDedupWindow(input.dedupWindow);

  const issues = [];
  const issueKeys = new Set();
  const duplicateMessages = [];
  const epochChanges = [];
  const attemptReports = [];

  const initialDuplicateGroups = findDuplicateGroups(initialRecords, producer, initialEpoch);
  for (const group of initialDuplicateGroups) {
    addIssue(issues, issueKeys, {
      severity: 'error',
      code: 'DUPLICATE_SEQUENCE_IN_BATCH',
      attemptNumber: 1,
      attemptName: 'initial',
      producer,
      epoch: initialEpoch,
      sequences: [group.sequence],
      recordIndexes: group.recordIndexes,
      message: `Sequence ${group.sequence} appears ${group.recordIndexes.length} times in the initial batch.`
    });
  }

  const attempts = [
    buildAttempt({
      attemptNumber: 1,
      name: 'initial',
      phase: 'initial',
      producer,
      epoch: initialEpoch,
      baseSequence,
      records: input.records ?? [],
      brokerResponse: input.brokerResponse ?? null,
      reason: input.reason ?? null
    }),
    ...normalizeRetryAttempts(input.retry, input)
  ];

  const ledger = new Map();
  for (const entry of dedupWindow.snapshot().entries) {
    ledger.set(identityKey(entry.producer, entry.epoch, entry.sequence), {
      ...entry,
      source: entry.source ?? 'dedup_window_seed'
    });
  }

  const messages = initialRecords.map((record, index) => ({
    messageId: record.messageId ?? `record-${index + 1}`,
    recordIndex: index,
    sequence: record.sequence,
    explicitSequence: record.explicitSequence,
    producer,
    epoch: initialEpoch,
    finalStatus: 'pending',
    committed: false,
    canonicalCommit: null,
    commits: [],
    duplicateCount: 0,
    duplicateOccurrences: [],
    attemptResults: [],
    issueCodes: []
  }));

  let previousEpoch = initialEpoch;
  for (const attempt of attempts) {
    const epochRegressed = attempt.epoch < previousEpoch;
    if (attempt.epoch !== previousEpoch) {
      epochChanges.push({
        fromEpoch: previousEpoch,
        toEpoch: attempt.epoch,
        direction: attempt.epoch > previousEpoch ? 'advanced' : 'regressed',
        attemptNumber: attempt.attemptNumber,
        attemptName: attempt.name,
        reason: attempt.reason
      });
    }
    previousEpoch = attempt.epoch;

    const report = processAttempt(attempt, {
      messages,
      ledger,
      dedupWindow,
      duplicateMessages,
      issues,
      issueKeys
    }, { epochRegressed });
    attemptReports.push(report);
  }

  for (const message of messages) {
    message.committed = message.canonicalCommit !== null;
    if (message.committed && message.finalStatus !== 'invalid_sequence') {
      message.finalStatus = 'committed';
    }
  }

  const missingSequences = buildMissingSequences(attempts, ledger, attemptReports);
  const recoveryActions = buildRecoveryActions({
    duplicateMessages,
    missingSequences,
    epochChanges,
    attemptReports,
    issues,
    dedupWindow
  });

  const unresolvedMissing = missingSequences.filter(item => !item.supersededByEpochTransition);

  return {
    schemaVersion: '1.0.0',
    simulated: true,
    simulationNotice: SIMULATION_NOTICE,
    summary: {
      producer,
      initialEpoch,
      currentEpoch: Math.max(...attempts.map(attempt => attempt.epoch)),
      baseSequence,
      recordCount: messages.length,
      attemptCount: attempts.length,
      committedMessageCount: messages.filter(message => message.committed).length,
      duplicateOccurrenceCount: duplicateMessages.length,
      duplicateWriteCount: duplicateMessages.filter(event => event.duplicateWrite).length,
      duplicateSequenceInBatchCount: duplicateMessages.filter(event => event.kind === 'batch_sequence').length,
      missingSequenceCount: missingSequences.length,
      unresolvedMissingSequenceCount: unresolvedMissing.length,
      epochChangeCount: epochChanges.length,
      issueCount: issues.length,
      recoveryActionCount: recoveryActions.length
    },
    messages,
    attempts: attemptReports,
    duplicateMessages,
    duplicates: duplicateMessages,
    missingSequences,
    epochChanges,
    issues,
    recoveryActions,
    dedupWindow: dedupWindow.snapshot()
  };
}

export const validateBatch = validateBatchScenario;
