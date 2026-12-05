import { normalizeEpoch, normalizeSequence } from './sequence.js';

const ACCEPTED_STATUSES = new Set([
  'accepted', 'ack', 'acked', 'acknowledged', 'commit', 'committed',
  'ok', 'success', 'successful', 'complete', 'completed'
]);

const REJECTED_STATUSES = new Set([
  'rejected', 'reject', 'failed', 'failure', 'error', 'denied',
  'deny', 'not_accepted', 'unsuccessful', 'fenced', 'epoch_mismatch'
]);

function asBoolean(value) {
  if (typeof value === 'boolean') {
    return value;
  }
  if (value === 'true') {
    return true;
  }
  if (value === 'false') {
    return false;
  }
  return undefined;
}

export function normalizeError(error) {
  if (error === null || error === undefined) {
    return null;
  }
  if (typeof error === 'string') {
    return { code: 'BROKER_ERROR', message: error, retryable: null, fatal: null, epoch: null };
  }
  if (typeof error !== 'object' || Array.isArray(error)) {
    throw new TypeError('broker error must be a string or object');
  }

  const code = error.code ?? error.errorCode ?? error.type ?? 'BROKER_ERROR';
  const message = error.message ?? error.errorMessage ?? String(code);
  const epochValue = error.epoch ?? error.producerEpoch ?? error.currentEpoch ?? null;

  return {
    code: String(code),
    message: String(message),
    retryable: asBoolean(error.retryable) ?? (typeof error.retryable === 'boolean' ? error.retryable : null),
    fatal: asBoolean(error.fatal) ?? asBoolean(error.nonRetryable) ?? null,
    epoch: epochValue === null ? null : normalizeEpoch(epochValue, 'broker error epoch')
  };
}

function sequenceFromItem(item) {
  if (typeof item === 'number') {
    return item;
  }
  if (typeof item === 'string' && item.trim() !== '') {
    return Number(item);
  }
  if (item && typeof item === 'object') {
    return item.sequence ?? item.seq ?? item.sequenceNumber ?? item.sequence_no ?? null;
  }
  return null;
}

export function normalizeBrokerResponse(response = null) {
  if (response === null || response === undefined) {
    return {
      provided: false,
      outcome: 'unknown',
      ok: null,
      status: null,
      acceptedSequences: [],
      rejectedSequences: [],
      outcomes: new Map(),
      error: null,
      brokerEpoch: null,
      fenced: false,
      acknowledgesAll: false,
      raw: null
    };
  }

  if (typeof response !== 'object' || Array.isArray(response)) {
    throw new TypeError('brokerResponse must be an object');
  }

  const acceptedSequences = new Set();
  const rejectedSequences = new Set();
  const outcomes = new Map();

  const setOutcome = (sequence, patch) => {
    const normalizedSequence = normalizeSequence(sequence, 'broker result sequence');
    const existing = outcomes.get(normalizedSequence) ?? { sequence: normalizedSequence };
    outcomes.set(normalizedSequence, { ...existing, ...patch, sequence: normalizedSequence });
  };

  const addAccepted = (sequence, detail = {}) => {
    const normalizedSequence = normalizeSequence(sequence, 'broker accepted sequence');
    acceptedSequences.add(normalizedSequence);
    setOutcome(normalizedSequence, { accepted: true, ...detail });
  };

  const addRejected = (sequence, detail = {}) => {
    const normalizedSequence = normalizeSequence(sequence, 'broker rejected sequence');
    rejectedSequences.add(normalizedSequence);
    setOutcome(normalizedSequence, { accepted: false, ...detail });
  };

  const addSequenceList = (value, add) => {
    if (!Array.isArray(value)) {
      return;
    }
    for (const item of value) {
      if (item === null || item === undefined) {
        continue;
      }
      if (typeof item === 'object') {
        const sequence = sequenceFromItem(item);
        if (sequence === null) {
          continue;
        }
        add(sequence, {
          offset: item.offset ?? item.baseOffset ?? item.logOffset ?? null,
          raw: item
        });
      } else {
        add(item);
      }
    }
  };

  for (const field of [
    'acceptedSequences', 'acceptedSequence', 'committedSequences',
    'acknowledgedSequences', 'acceptedSequenceNumbers'
  ]) {
    addSequenceList(response[field], addAccepted);
  }
  addSequenceList(response.accepted, addAccepted);

  for (const field of [
    'rejectedSequences', 'rejectedSequence', 'failedSequences',
    'deniedSequences', 'notAcceptedSequences'
  ]) {
    addSequenceList(response[field], addRejected);
  }
  addSequenceList(response.rejected, addRejected);
  addSequenceList(response.failed, addRejected);

  for (const field of ['results', 'outcomes', 'acks', 'acknowledgements', 'responses', 'items']) {
    const list = response[field];
    if (!Array.isArray(list)) {
      continue;
    }

    for (const item of list) {
      if (item === null || item === undefined) {
        continue;
      }
      if (typeof item !== 'object') {
        addAccepted(item);
        continue;
      }

      const sequence = sequenceFromItem(item);
      if (sequence === null) {
        continue;
      }

      const status = String(item.status ?? item.state ?? item.outcome ?? '').trim().toLowerCase();
      let accepted = asBoolean(item.accepted ?? item.ok ?? item.committed ?? item.success ?? item.acknowledged ?? item.acked);
      let rejected = asBoolean(item.rejected ?? item.failed ?? item.denied);

      if (accepted === undefined && status) {
        accepted = ACCEPTED_STATUSES.has(status) ? true : undefined;
      }
      if (rejected === undefined && status) {
        rejected = REJECTED_STATUSES.has(status)
          || /(reject|fail|error|denied|fenc|epoch)/.test(status)
          ? true
          : undefined;
      }

      const patch = {
        offset: item.offset ?? item.baseOffset ?? item.logOffset ?? null,
        error: item.error ? normalizeError(item.error) : null,
        raw: item
      };

      if (accepted === true) {
        addAccepted(sequence, patch);
      } else if (accepted === false || rejected === true) {
        addRejected(sequence, patch);
      } else if (rejected === false) {
        addAccepted(sequence, patch);
      } else {
        setOutcome(sequence, patch);
      }
    }
  }

  const rawStatus = response.status ?? response.state ?? response.outcome ?? null;
  const status = rawStatus === null || rawStatus === undefined ? null : String(rawStatus).toLowerCase();
  const ok = asBoolean(response.ok) ?? asBoolean(response.success);
  const error = normalizeError(response.error ?? response.errorDetails ?? response.errorInfo ?? null);
  const brokerEpochValue = response.brokerEpoch ?? response.currentEpoch ?? error?.epoch ?? null;
  const brokerEpoch = brokerEpochValue === null ? null : normalizeEpoch(brokerEpochValue, 'broker epoch');
  const errorCode = error?.code ?? '';
  const errorMessage = error?.message ?? '';
  const fenced = response.fenced === true
    || response.epochConflict === true
    || response.producerFenced === true
    || /(invalid_producer_epoch|producer_epoch_mismatch|producer_fenced|epoch_mismatch|fenced)/i.test(errorCode)
    || /producer epoch|epoch mismatch|producer fenced|fenced by/i.test(errorMessage);

  let outcome = 'unknown';
  if (status) {
    if (['success', 'succeeded', 'ok', 'accepted', 'committed', 'complete', 'completed'].includes(status)) {
      outcome = 'success';
    } else if (['partial', 'partial_success', 'partial_accept', 'partially_accepted'].includes(status)) {
      outcome = 'partial';
    } else if (['error', 'failed', 'failure', 'rejected', 'timeout'].includes(status)) {
      outcome = 'error';
    }
  }

  if (outcome === 'unknown') {
    if (ok === false || error) {
      outcome = acceptedSequences.size > 0 ? 'partial' : 'error';
    } else if (ok === true) {
      outcome = 'success';
    } else if (acceptedSequences.size > 0) {
      outcome = 'accepted';
    }
  }

  const acknowledgesAll = acceptedSequences.size === 0
    && rejectedSequences.size === 0
    && ok === true
    && !error;

  return {
    provided: Object.keys(response).length > 0,
    outcome,
    ok,
    status,
    acceptedSequences: [...acceptedSequences].sort((left, right) => left - right),
    rejectedSequences: [...rejectedSequences].sort((left, right) => left - right),
    outcomes,
    error,
    brokerEpoch,
    fenced,
    acknowledgesAll,
    raw: response
  };
}
