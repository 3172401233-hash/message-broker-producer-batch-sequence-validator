export function normalizeProducerId(value) {
  if (typeof value !== 'string' || value.trim() === '') {
    throw new TypeError('producer must be a non-empty string');
  }
  return value.trim();
}

export function normalizeEpoch(value, field = 'epoch') {
  const numeric = typeof value === 'string' && value.trim() !== '' ? Number(value) : value;
  if (!Number.isSafeInteger(numeric) || numeric < 0) {
    throw new TypeError(`${field} must be a non-negative safe integer`);
  }
  return numeric;
}

export function normalizeSequence(value, field = 'sequence') {
  const numeric = typeof value === 'string' && value.trim() !== '' ? Number(value) : value;
  if (!Number.isSafeInteger(numeric) || numeric < 0) {
    throw new TypeError(`${field} must be a non-negative safe integer`);
  }
  return numeric;
}

export function identityKey(producer, epoch, sequence) {
  return JSON.stringify([producer, epoch, sequence]);
}

export function assignRecordSequences(records, baseSequence) {
  if (!Array.isArray(records)) {
    throw new TypeError('records must be an array');
  }

  return records.map((record, index) => {
    if (record === null || typeof record !== 'object' || Array.isArray(record)) {
      throw new TypeError(`records[${index}] must be an object`);
    }

    const explicitSequence = record.sequence ?? record.seq ?? record.sequenceNumber;
    const sequence = explicitSequence === undefined
      ? baseSequence + index
      : normalizeSequence(explicitSequence, `records[${index}].sequence`);
    const messageId = record.id
      ?? record.messageId
      ?? record.message_id
      ?? record.clientMessageId
      ?? record.dedupKey
      ?? null;

    return {
      index,
      record,
      messageId: messageId === null || messageId === undefined ? null : String(messageId),
      sequence,
      explicitSequence: explicitSequence !== undefined
    };
  });
}

export function sequenceRange(baseSequence, count) {
  return Array.from({ length: count }, (_, index) => baseSequence + index);
}
