import { useState, useEffect, useRef, useCallback } from 'react'

// How many of the most recent finished runs to check for table-level issues (one request).
const MAX_RUNS_CHECKED = 50

/**
 * Table-level issues for finished runs: tables whose column metadata was only partly
 * written because the model's output didn't match the columns it was sent. The job run
 * itself still reports SUCCESS in that case, so without this the app shows it as clean.
 *
 * Fetches GET /api/jobs/issues once per change in the set of finished runs, and flags
 * runs that finished while this page was open so the page can show a notification.
 *
 * @param {any[]} activeRuns - runs not yet in a terminal state
 * @param {any[]} completedRuns - runs in a terminal state (newest first)
 * @returns {{
 *   issuesByRun: Record<string, any[]>,
 *   alerts: { runId: string, jobName: string, issues: any[] }[],
 *   dismissAlert: (runId: string) => void,
 * }}
 */
export function useRunIssues(activeRuns, completedRuns) {
  const [issuesByRun, setIssuesByRun] = useState({})
  const [justFinished, setJustFinished] = useState([])
  const [dismissed, setDismissed] = useState([])
  const prevActiveRef = useRef(new Set())

  const completedIds = completedRuns.slice(0, MAX_RUNS_CHECKED).map(r => String(r.run_id))
  const completedKey = completedIds.join(',')
  const activeKey = activeRuns.map(r => String(r.run_id)).join(',')

  // Runs that were active on a previous render and are now finished.
  useEffect(() => {
    const done = new Set(completedIds)
    const finished = [...prevActiveRef.current].filter(id => done.has(id))
    if (finished.length) setJustFinished(prev => [...new Set([...prev, ...finished])])
    prevActiveRef.current = new Set(activeRuns.map(r => String(r.run_id)))
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [activeKey, completedKey])

  useEffect(() => {
    if (!completedKey) return
    let cancelled = false
    fetch(`/api/jobs/issues?run_ids=${encodeURIComponent(completedKey)}`)
      .then(r => (r.ok ? r.json() : {}))
      .then(data => { if (!cancelled) setIssuesByRun(data || {}) })
      .catch(() => { /* issue lookup is non-critical; show runs without it */ })
    return () => { cancelled = true }
  }, [completedKey])

  const dismissAlert = useCallback(runId => setDismissed(prev => [...prev, String(runId)]), [])

  const alerts = justFinished
    .filter(id => !dismissed.includes(id) && issuesByRun[id]?.length)
    .map(id => ({
      runId: id,
      jobName: completedRuns.find(r => String(r.run_id) === id)?.job_name || '',
      issues: issuesByRun[id],
    }))

  return { issuesByRun, alerts, dismissAlert }
}
