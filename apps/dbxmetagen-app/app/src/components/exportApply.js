// Pure helpers for the Export & Apply panels (MetadataReview.jsx). No React here so the
// logic can be unit-tested with `node --test` (see exportApply.test.mjs).

// What apply would do with one statement, given the preview's cached UC state.
// MUST mirror _stmt_policy_outcome in api_server.py: certified wins, "keep existing" only
// covers comments, and unknown state (unparsed statement or failed UC read) applies.
export function previewOutcome(info, skipExisting, blockCertified) {
  if (!info) return 'apply'
  if (blockCertified && info.certified) return 'blocked'
  if (skipExisting && (info.kind === 'table_comment' || info.kind === 'column_comment') && info.has_existing_comment) {
    return 'skipped'
  }
  return 'apply'
}

// Per-statement preview rows plus counts, recomputed whenever the checkboxes change.
export function previewRows(statements = [], statementInfo = [], skipExisting = false, blockCertified = false) {
  const rows = statements.map((statement, i) => {
    const info = statementInfo?.[i] || null
    return { statement, info, outcome: previewOutcome(info, skipExisting, blockCertified) }
  })
  const counts = { apply: 0, skipped: 0, blocked: 0 }
  for (const r of rows) counts[r.outcome] += 1
  return { rows, counts }
}

// Whether "certified" statements are skipped on apply, from the deployment policy and the
// warn-mode checkbox (same resolution as applyDdl's certified_policy param).
export function blocksCertified(policy, skipCertified) {
  return policy === 'block' || (policy === 'warn' && !!skipCertified)
}

// Counts for the apply summary, from the apply log.
export function applySummary(log = []) {
  const counts = { applied: 0, skipped: 0, blocked: 0, error: 0 }
  for (const e of log) if (e.outcome in counts) counts[e.outcome] += 1
  return counts
}
