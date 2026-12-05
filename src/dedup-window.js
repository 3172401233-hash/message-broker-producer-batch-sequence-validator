import { normalizeEpoch, normalizeProducerId, normalizeSequence } from './sequence.js';

function normalizeCapacity(value, field) {
  const numeric = typeof value === 'string' ? Number(value) : value;
  if (!Number.isSafeInteger(numeric) || numeric <= 0) {
    throw new TypeError(`${field} must be a positive safe integer`);
  }
  return numeric;
}

export class DedupWindow {
  constructor(options = {}) {
    const resolved = typeof options === 'number' ? { capacity: options } : options ?? {};
    if (Array.isArray(resolved)) {
      resolved = { entries: resolved };
    }

    this.capacity = normalizeCapacity(
      resolved.capacity ?? resolved.size ?? resolved.windowSize ?? 1024,
      'dedupWindow.capacity'
    );
    this.span = resolved.span ?? resolved.sequenceSpan ?? null;
    if (this.span !== null) {
      this.span = normalizeCapacity(this.span, 'dedupWindow.span');
    }
    this.ttlMs = resolved.ttlMs ?? resolved.windowMs ?? null;
    if (this.ttlMs !== null) {
      this.ttlMs = normalizeCapacity(this.ttlMs, 'dedupWindow.ttlMs');
    }

    this.now = typeof resolved.now === 'function'
      ? resolved.now
      : typeof resolved.now === 'number'
        ? () => resolved.now
        : () => Date.now();

    this.sessions = new Map();
    this.evictions = [];

    const seeds = resolved.entries ?? resolved.seen ?? resolved.keys ?? [];
    if (!Array.isArray(seeds)) {
      throw new TypeError('dedupWindow.entries must be an array');
    }
    for (const entry of seeds) {
      this.remember(entry, { source: 'seed' });
    }
  }

  sessionKey(producer, epoch) {
    return JSON.stringify([producer, epoch]);
  }

  getSession(producer, epoch, create = false) {
    const key = this.sessionKey(producer, epoch);
    let session = this.sessions.get(key);
    if (!session && create) {
      session = new Map();
      this.sessions.set(key, session);
    }
    return session ?? null;
  }

  currentTime() {
    return this.now();
  }

  isExpired(entry, now = this.currentTime()) {
    return entry.expiresAt !== null
      && entry.expiresAt !== undefined
      && Number.isFinite(entry.expiresAt)
      && now > entry.expiresAt;
  }

  remember(input, metadata = {}) {
    if (!input || typeof input !== 'object') {
      throw new TypeError('dedup entry must be an object');
    }

    const producer = normalizeProducerId(input.producer);
    const epoch = normalizeEpoch(input.epoch);
    const sequence = normalizeSequence(input.sequence);
    const now = this.currentTime();
    const session = this.getSession(producer, epoch, true);
    const previous = session.get(sequence);
    const firstSeenAt = input.acceptedAt ?? input.at ?? input.firstSeenAt ?? previous?.firstSeenAt ?? now;

    const entry = {
      ...input,
      producer,
      epoch,
      sequence,
      firstSeenAt,
      lastSeenAt: now,
      source: metadata.source ?? input.source ?? 'broker_acceptance',
      expiresAt: null
    };
    if (this.ttlMs !== null) {
      entry.expiresAt = input.expiresAt ?? firstSeenAt + this.ttlMs;
    }

    session.set(sequence, entry);
    this.pruneSession(session, now);
    return entry;
  }

  get(producer, epoch, sequence) {
    const session = this.getSession(producer, epoch);
    const entry = session?.get(sequence) ?? null;
    if (!entry) {
      return null;
    }
    if (this.isExpired(entry)) {
      session.delete(sequence);
      this.evictions.push({ producer, epoch, sequence, reason: 'ttl' });
      return null;
    }
    return entry;
  }

  has(producer, epoch, sequence) {
    return this.get(producer, epoch, sequence) !== null;
  }

  pruneSession(session, now) {
    for (const [sequence, entry] of session) {
      if (this.isExpired(entry, now)) {
        session.delete(sequence);
        this.evictions.push({ producer: entry.producer, epoch: entry.epoch, sequence, reason: 'ttl' });
      }
    }

    if (this.span !== null && session.size > 0) {
      const maxSequence = Math.max(...session.keys());
      const floor = maxSequence - this.span + 1;
      for (const [sequence, entry] of session) {
        if (sequence < floor) {
          session.delete(sequence);
          this.evictions.push({ producer: entry.producer, epoch: entry.epoch, sequence, reason: 'sequence-span' });
        }
      }
    }

    if (session.size > this.capacity) {
      const orderedSequences = [...session.keys()].sort((left, right) => left - right);
      const removeCount = session.size - this.capacity;
      for (const sequence of orderedSequences.slice(0, removeCount)) {
        const entry = session.get(sequence);
        session.delete(sequence);
        this.evictions.push({
          producer: entry?.producer,
          epoch: entry?.epoch,
          sequence,
          reason: 'capacity'
        });
      }
    }
  }

  snapshot() {
    const entries = [];
    for (const session of this.sessions.values()) {
      for (const entry of session.values()) {
        if (!this.isExpired(entry)) {
          entries.push({ ...entry });
        }
      }
    }
    return {
      capacity: this.capacity,
      span: this.span,
      ttlMs: this.ttlMs,
      size: entries.length,
      evictions: [...this.evictions],
      entries
    };
  }
}
