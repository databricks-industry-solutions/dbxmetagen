import { apiFetch } from '../deployment'
import { useState, useEffect, useRef, useCallback, createContext, useContext, createElement } from 'react'

// Terminal Databricks run lifecycle states — a run in one of these is finished
// (success or otherwise) and no longer polled.
export const TERMINAL_STATES = new Set(['TERMINATED', 'SKIPPED', 'INTERNAL_ERROR'])

// Which page a run belongs to, by job name. Core-metadata generation runs show on
// the Generate Metadata page; the advanced analytics pipeline (and its downstream
// ontology/FK/semantic/graph work) shows in the Semantic Layer's advanced section.
const ADVANCED_JOB_RE = /(analytics_pipeline|ontology|fk_prediction|semantic|profiling|graph|lakebase|\bsync\b)/i
export function classifyRun(run) {
  return ADVANCED_JOB_RE.test(run?.job_name || '') ? 'advanced' : 'core'
}

/**
 * Shared job run + poll machinery for triggering dbxmetagen Databricks jobs and
 * tracking their live status. Extracted from BatchJobs so both the Generate
 * Metadata section and the Semantic Layer foundation gate drive jobs through one
 * implementation (single source of truth for POST /api/jobs/run and status polling).
 *
 * Loads the job list (/api/jobs) and recent run history (/api/jobs/runs) on mount,
 * polls active runs every 5s, and exposes helpers to start a job by name-suffix.
 *
 * @param {object} [opts]
 * @param {(msg: string) => void} [opts.onJobsError] - called if the job list fails to load
 * @returns {{
 *   jobs: any[], runHistory: any[], activeRuns: any[], completedRuns: any[],
 *   runningAction: string|null, runError: string|null, setRunError: Function,
 *   findJob: (suffix: string) => any, runJob: Function, refreshRuns: Function,
 * }}
 */
export function useJobRunner({ onJobsError } = {}) {
  const [jobs, setJobs] = useState([])
  const [runHistory, setRunHistory] = useState([])
  const [runningAction, setRunningAction] = useState(null)
  const [runError, setRunError] = useState(null)
  const [jobsError, setJobsError] = useState(null)
  const pollRef = useRef(null)
  const runHistoryRef = useRef(runHistory)
  const onJobsErrorRef = useRef(onJobsError)

  useEffect(() => { onJobsErrorRef.current = onJobsError }, [onJobsError])
  useEffect(() => { runHistoryRef.current = runHistory }, [runHistory])

  // Load job list + recent run history on mount.
  useEffect(() => {
    apiFetch('/api/jobs')
      .then(r => { if (!r.ok) throw new Error(`${r.status} ${r.statusText}`); return r.json() })
      .then(setJobs)
      .catch(e => { const m = `Failed to load jobs: ${e.message}`; setJobsError(m); onJobsErrorRef.current?.(m) })
    apiFetch('/api/jobs/runs')
      .then(r => r.ok ? r.json() : [])
      .then(runs => setRunHistory(runs.map(r => ({ ...r, _polling: false }))))
      .catch(() => { /* run history is non-critical; leave empty */ })
  }, [])

  const pollActiveRuns = useCallback(async () => {
    const active = runHistoryRef.current.filter(r => !TERMINAL_STATES.has(r.state))
    if (active.length === 0) return
    const updates = await Promise.all(active.map(async (r) => {
      try {
        const res = await apiFetch(`/api/jobs/${r.run_id}/status`)
        if (!res.ok) return null
        return await res.json()
      } catch { return null }
    }))
    setRunHistory(prev => prev.map(r => {
      const upd = updates.find(u => u && u.run_id === r.run_id)
      return upd ? { ...r, ...upd } : r
    }))
  }, [])

  // Poll active runs every 5s while any run is non-terminal.
  useEffect(() => {
    const hasActive = runHistory.some(r => !TERMINAL_STATES.has(r.state))
    if (hasActive && !pollRef.current) {
      pollRef.current = setInterval(pollActiveRuns, 5000)
    } else if (!hasActive && pollRef.current) {
      clearInterval(pollRef.current)
      pollRef.current = null
    }
    return () => { if (pollRef.current) { clearInterval(pollRef.current); pollRef.current = null } }
  }, [runHistory, pollActiveRuns])

  const findJob = useCallback((suffix) => jobs.find(j => j.name?.endsWith(suffix)), [jobs])

  // Start a job by job-name suffix (resolved to job_id when the job list is
  // loaded). Returns the optimistic run object (with run_id) on success, or null.
  const runJob = useCallback(async (jobNameSuffix, params = {}, actionKey = 'default') => {
    setRunningAction(actionKey)
    setRunError(null)
    let newRun = null
    try {
      const match = jobs.find(j => j.name?.endsWith(jobNameSuffix))
      const body = match ? { job_id: match.job_id, ...params } : { job_name: jobNameSuffix, ...params }
      const res = await apiFetch('/api/jobs/run', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(body),
      })
      const data = await res.json().catch(() => ({}))
      if (!res.ok) { setRunError(data.detail || `Failed to start job (${res.status})`); setRunningAction(null); return null }
      newRun = {
        ...data,
        job_name: match?.name || jobNameSuffix,
        state: 'PENDING', result: null, tasks: [],
        run_page_url: null, state_message: null,
      }
      setRunHistory(prev => [newRun, ...prev])
    } catch (e) { setRunError(e.message) }
    setRunningAction(null)
    return newRun
  }, [jobs])

  const refreshRuns = useCallback(() => {
    apiFetch('/api/jobs/runs')
      .then(r => r.ok ? r.json() : [])
      .then(runs => setRunHistory(runs.map(r => ({ ...r, _polling: false }))))
      .catch(() => {})
  }, [])

  // Cancel an in-progress run (#229.2). Marks it _cancelling optimistically; the
  // 5s poll then reflects the TERMINATED/CANCELLED state the backend reports.
  const cancelRun = useCallback(async (runId) => {
    setRunHistory(prev => prev.map(r => r.run_id === runId ? { ...r, _cancelling: true } : r))
    try {
      const res = await apiFetch(`/api/jobs/${runId}/cancel`, { method: 'POST' })
      if (!res.ok) {
        setRunHistory(prev => prev.map(r => r.run_id === runId ? { ...r, _cancelling: false } : r))
        const j = await res.json().catch(() => ({}))
        setRunError(j.detail || `Failed to cancel run ${runId}`)
        return false
      }
      return true
    } catch (e) {
      setRunHistory(prev => prev.map(r => r.run_id === runId ? { ...r, _cancelling: false } : r))
      setRunError(e.message)
      return false
    }
  }, [])

  // Poll a single run to terminal state. Returns the final result_state string
  // ('SUCCESS' | 'FAILED' | ...) or 'UNKNOWN'. Used to sequence dependent jobs
  // (e.g. rebuild the knowledge graph BEFORE re-indexing docs from it). Gives up
  // after maxMs and returns 'TIMEOUT' so callers don't hang forever.
  const waitForRun = useCallback(async (runId, { intervalMs = 5000, maxMs = 30 * 60 * 1000 } = {}) => {
    if (!runId) return 'UNKNOWN'
    const deadline = Date.now() + maxMs
    while (Date.now() < deadline) {
      await new Promise(res => setTimeout(res, intervalMs))
      let data
      try {
        const res = await apiFetch(`/api/jobs/${runId}/status`)
        if (!res.ok) continue
        data = await res.json()
      } catch { continue }
      if (data && TERMINAL_STATES.has(data.state)) return data.result || 'UNKNOWN'
    }
    return 'TIMEOUT'
  }, [])

  const activeRuns = runHistory.filter(r => !TERMINAL_STATES.has(r.state))
  const completedRuns = runHistory.filter(r => TERMINAL_STATES.has(r.state))

  return {
    jobs, runHistory, activeRuns, completedRuns,
    runningAction, runError, setRunError, jobsError,
    findJob, runJob, refreshRuns, setRunHistory, waitForRun, cancelRun,
  }
}

const JobRunnerContext = createContext(null)

/**
 * App-level provider so every screen shares ONE job runner instance: one
 * /api/jobs + /api/jobs/runs load, one 5s poll, and a single run-history list
 * (a run launched anywhere shows up everywhere). Wrap the app once.
 * (createElement, not JSX, because this is a .js module.)
 */
export function JobRunnerProvider({ children }) {
  const runner = useJobRunner()
  return createElement(JobRunnerContext.Provider, { value: runner }, children)
}

/** Consume the shared runner. Requires <JobRunnerProvider> above it (mounted
 *  once in main.jsx); throws a clear error otherwise instead of a cryptic
 *  destructure-of-null. */
export function useSharedJobRunner() {
  const ctx = useContext(JobRunnerContext)
  if (!ctx) throw new Error('useSharedJobRunner must be used within <JobRunnerProvider>')
  return ctx
}

