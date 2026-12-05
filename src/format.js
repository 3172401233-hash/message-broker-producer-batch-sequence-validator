function formatSequenceTarget(item) {
  return `${item.producer}:${item.epoch}:${item.sequence}`;
}

function formatMessage(message) {
  const duplicate = message.duplicateCount > 0 ? `, duplicates=${message.duplicateCount}` : '';
  let commit = '';
  if (message.canonicalCommit) {
    const commitView = message.canonicalCommit;
    const sequenceMoved = commitView.epoch !== message.epoch || commitView.sequence !== message.sequence;
    const committedAs = sequenceMoved
      ? ` committedAs=${commitView.epoch}:${commitView.sequence}`
      : '';
    commit = ` commit=attempt#${commitView.attemptNumber}${committedAs} offset=${commitView.offset ?? 'n/a'}`;
  }
  return `  - [${message.finalStatus}] #${message.recordIndex + 1} ${message.messageId} originalSeq=${message.epoch}:${message.sequence}${duplicate}${commit}`;
}

export function formatTextReport(report) {
  const lines = [];
  const summary = report.summary;

  lines.push('Batch sequence validation (SIMULATED broker states)');
  lines.push('=====================================================');
  lines.push(`Producer: ${summary.producer}`);
  lines.push(`Initial epoch: ${summary.initialEpoch} | Current epoch: ${summary.currentEpoch}`);
  lines.push(`Base sequence: ${summary.baseSequence} | Records: ${summary.recordCount} | Attempts: ${summary.attemptCount}`);
  lines.push(`Committed messages: ${summary.committedMessageCount}/${summary.recordCount}`);
  lines.push(`Duplicate occurrences: ${summary.duplicateOccurrenceCount} (raw duplicate writes: ${summary.duplicateWriteCount})`);
  lines.push(`Missing sequences: ${summary.missingSequenceCount} (unresolved: ${summary.unresolvedMissingSequenceCount})`);
  lines.push(`Epoch changes: ${summary.epochChangeCount} | Issues: ${summary.issueCount} | Recovery actions: ${summary.recoveryActionCount}`);
  lines.push('');

  lines.push('Message commit status:');
  report.messages.forEach(message => lines.push(formatMessage(message)));
  lines.push('');

  lines.push('Duplicate messages:');
  if (report.duplicateMessages.length === 0) {
    lines.push('  - none');
  } else {
    for (const duplicate of report.duplicateMessages) {
      lines.push(
        `  - ${duplicate.id} ${duplicate.kind} ${formatSequenceTarget(duplicate)} `
        + `message=${duplicate.messageId ?? 'n/a'} attempt#${duplicate.attemptNumber} `
        + `duplicateWrite=${duplicate.duplicateWrite} inWindow=${duplicate.inDedupWindow}`
      );
    }
  }
  lines.push('');

  lines.push('Missing sequences:');
  if (report.missingSequences.length === 0) {
    lines.push('  - none');
  } else {
    for (const missing of report.missingSequences) {
      lines.push(
        `  - ${formatSequenceTarget(missing)} message=${missing.messageId ?? 'n/a'} `
        + `status=${missing.effectiveStatus} superseded=${missing.supersededByEpochTransition}`
      );
      lines.push(`    reason: ${missing.reason}`);
    }
  }
  lines.push('');

  lines.push('Epoch changes:');
  if (report.epochChanges.length === 0) {
    lines.push('  - none');
  } else {
    for (const change of report.epochChanges) {
      lines.push(`  - attempt#${change.attemptNumber}: ${change.fromEpoch} -> ${change.toEpoch} (${change.direction})`);
    }
  }
  lines.push('');

  lines.push('Recovery actions:');
  for (const action of report.recoveryActions) {
    lines.push(`  ${action.order}. [${action.severity}] ${action.code} — ${action.title}`);
    lines.push(`     ${action.message}`);
    for (const step of action.steps) {
      lines.push(`     - ${step}`);
    }
  }
  lines.push('');
  lines.push(report.simulationNotice);

  return lines.join('\n');
}
