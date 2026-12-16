import React, { useEffect, useRef, useState } from 'react'
import { useSharedJobRunner, TERMINAL_STATES, classifyRun } from '../hooks/useJobRunner'
import { summarizeIssues, runsToCheck } from './runIssues'

// Notifies when a metadata generation run finishes with failed or partially generated
// tables. A run can "succeed" while individual tables failed or lost a chunk of columns to
// malformed model output; those only show up in table_processing_log, so we check it
// (via /api/metadata/processing-issues) whenever a core generation run reaches a terminal
// state, plus once on load for recent runs that finished while the app was closed.

const DISMISSED_KEY = 'dbxmetagen.dismissedRunIssues'
const MAX_TABLES_SHOWN = 20

function loadDismissed() {
  try { return new Set(JSON.parse(localStorage.getItem(DISMISSED_KEY) || '[]')) } catch { return new Set() }
}

function saveDismissed(set) {
  try { localStorage.setItem(DISMISSED_KEY, JSON.stringify([...set].slice(-200))) } catch { /* ignore */ }
}

function IssueCard({ note, onDismiss }) {
  const [open, setOpen] = useState(false)
  const anyFailed = note.failed > 0
  const accent = anyFailed ? 'border-l-red-500 dark:border-l-red-500' : 'border-l-amber-500 dark:border-l-amber-500'
  const shown = note.issues.slice(0, MAX_TABLES_SHOWN)
  return (
    <div role="alert" className={`card border-l-4 ${accent} p-4 shadow-lg w-[26rem] max-w-[calc(100vw-2rem)]`}>
      <div className="flex items-start gap-3">
        <div className="flex-1 min-w-0">
          <p className="text-sm font-semibold text-slate-800 dark:text-slate-100">
            Run finished with {anyFailed ? 'errors' : 'partial results'}
          </p>
          <p className="text-xs text-slate-500 dark:text-slate-400 truncate" title={note.job_name}>
            {note.job_name || 'Metadata generation'} &middot; run {note.run_id}
          </p>
          <p className="text-sm text-slate-700 dark:text-slate-200 mt-1.5">{summarizeIssues(note)}.</p>
        </div>
        <button onClick={onDismiss} aria-label="Dismiss notification"
          className="text-slate-400 hover:text-slate-600 dark:hover:text-slate-200 text-lg leading-none">&times;</button>
      </div>
      {open && (
        <ul className="mt-3 max-h-60 overflow-y-auto space-y-2 text-xs">
          {shown.map(i => (
            <li key={`${i.table}|${i.mode}`} className="border-t border-slate-100 dark:border-dbx-navy-400/30 pt-2">
              <div className="flex items-center gap-2">
                <span className={`badge ${i.kind === 'failed'
                  ? 'bg-red-50 text-red-700 dark:bg-red-900/40 dark:text-red-300'
                  : 'bg-amber-50 text-amber-700 dark:bg-amber-900/40 dark:text-amber-300'}`}>
                  {i.kind === 'failed' ? 'Failed' : 'Partial'}
                </span>
                <span className="font-mono text-slate-700 dark:text-slate-200 truncate" title={i.table}>{i.table}</span>
                {i.mode && <span className="text-slate-400">{i.mode}</span>}
              </div>
              <p className="text-slate-500 dark:text-slate-400 mt-0.5 break-words">{i.status}</p>
              {i.missing_columns && (
                <p className="text-slate-400 mt-0.5 break-words">Missing: {i.missing_columns}</p>
              )}
            </li>
          ))}
          {note.issues.length > shown.length && (
            <li className="text-slate-400">+{note.issues.length - shown.length} more in table_processing_log</li>
          )}
        </ul>
      )}
      <div className="flex items-center gap-3 mt-3 text-xs">
        <button onClick={() => setOpen(o => !o)} className="text-dbx-teal hover:underline font-medium">
          {open ? 'Hide tables' : 'Show tables'}
        </button>
        {note.run_page_url && (
          <a href={note.run_page_url} target="_blank" rel="noreferrer" className="text-dbx-teal hover:underline font-medium">
            View run
          </a>
        )}
        <span className="text-slate-400 ml-auto">Re-run these tables to fill the gaps</span>
      </div>
    </div>
  )
}

export default function RunIssueNotifications() {
  const { runHistory } = useSharedJobRunner()
  const [notes, setNotes] = useState([])
  const seenActive = useRef(new Set())
  const checked = useRef(new Set())
  const didInitialScan = useRef(false)
  const dismissed = useRef(loadDismissed())

  useEffect(() => {
    // Includes a one-time scan of recent finished runs, so a run that ended while the app
    // was closed is still reported (dismissals persist, so this doesn't nag).
    const initialScan = !didInitialScan.current && runHistory.length > 0
    if (initialScan) didInitialScan.current = true
    const toCheck = runsToCheck(runHistory, {
      seenActive: seenActive.current, checked: checked.current, dismissed: dismissed.current,
      isCore: r => classifyRun(r) === 'core', terminal: TERMINAL_STATES, initialScan,
    })
    for (const r of toCheck) {
      checked.current.add(r.run_id)
      fetch(`/api/metadata/processing-issues?run_id=${encodeURIComponent(r.run_id)}`)
        .then(res => (res.ok ? res.json() : null))
        .then(data => {
          if (!data || !data.issues || data.issues.length === 0) return
          setNotes(prev => prev.some(n => n.run_id === r.run_id) ? prev : [...prev, {
            ...data, run_id: r.run_id, job_name: r.job_name, run_page_url: r.run_page_url,
          }])
        })
        .catch(() => { /* notifications are best-effort */ })
    }
  }, [runHistory])

  const dismiss = (runId) => {
    dismissed.current.add(String(runId))
    saveDismissed(dismissed.current)
    setNotes(prev => prev.filter(n => n.run_id !== runId))
  }

  if (notes.length === 0) return null
  return (
    <div className="fixed bottom-4 right-4 z-50 flex flex-col gap-3 items-end" aria-live="polite">
      {notes.map(n => <IssueCard key={n.run_id} note={n} onDismiss={() => dismiss(n.run_id)} />)}
    </div>
  )
}
