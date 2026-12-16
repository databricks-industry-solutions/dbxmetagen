import { useEffect, useState } from 'react'

/**
 * Failed / partially generated tables for a set of finished runs, for Run History badges.
 * One request per change in the set of run ids (GET /api/metadata/processing-issues/runs).
 * Returns { [run_id]: { failed, partial, issues } } for runs that had issues; others are absent.
 * The lookup is non-critical: on any error, runs simply show no badge.
 */
export function useRunIssueSummaries(runIds) {
  const [byRun, setByRun] = useState({})
  const key = runIds.map(String).join(',')

  useEffect(() => {
    if (!key) { setByRun({}); return }
    let cancelled = false
    fetch(`/api/metadata/processing-issues/runs?run_ids=${encodeURIComponent(key)}`)
      .then(r => (r.ok ? r.json() : {}))
      .then(data => { if (!cancelled) setByRun(data || {}) })
      .catch(() => {})
    return () => { cancelled = true }
  }, [key])

  return byRun
}
