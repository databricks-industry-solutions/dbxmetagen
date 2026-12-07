// Pure helpers for RunIssueNotifications (kept React-free so node --test can import them).

export const RECENT_MS = 24 * 60 * 60 * 1000
export const MAX_RECENT_CHECKS = 5

/** One-line summary, e.g. "1 table failed, 2 tables partially generated (25 columns missing metadata)". */
export function summarizeIssues({ failed = 0, partial = 0, issues = [] }) {
  const parts = []
  if (failed) parts.push(`${failed} table${failed === 1 ? '' : 's'} failed`)
  if (partial) {
    const missing = issues.filter(i => i.kind === 'partial').reduce((n, i) => n + (i.columns_missing || 0), 0)
    parts.push(`${partial} table${partial === 1 ? '' : 's'} partially generated` +
      (missing ? ` (${missing} column${missing === 1 ? '' : 's'} missing metadata)` : ''))
  }
  return parts.join(', ')
}

/**
 * Decide which runs to check for processing issues on this runHistory update.
 * Mutates seenActive (records core runs observed in a non-terminal state).
 *  - a core run seen running earlier in this session that is now terminal
 *  - on the initial scan only: core runs that finished and started within RECENT_MS
 * Already-checked and dismissed run ids are skipped.
 */
export function runsToCheck(runHistory, { seenActive, checked, dismissed, isCore, terminal, initialScan, now = Date.now() }) {
  const out = []
  const add = r => {
    if (out.includes(r) || checked.has(r.run_id) || dismissed.has(String(r.run_id))) return
    out.push(r)
  }
  for (const r of runHistory) {
    if (!r?.run_id || !isCore(r)) continue
    if (!terminal.has(r.state)) { seenActive.add(r.run_id); continue }
    if (seenActive.has(r.run_id)) add(r)
  }
  if (initialScan) {
    const cutoff = now - RECENT_MS
    runHistory
      .filter(r => r?.run_id && isCore(r) && terminal.has(r.state) && (r.start_time || 0) >= cutoff)
      .slice(0, MAX_RECENT_CHECKS)
      .forEach(add)
  }
  return out
}
