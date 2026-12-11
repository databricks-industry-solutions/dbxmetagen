import React, { useState } from 'react'
import { previewRows, applySummary } from './exportApply'

const CATEGORY_LABEL = { comments: 'Comments', domain: 'Domain tags', sensitivity: 'Sensitivity tags',
  ontology: 'Ontology tags', fk: 'Foreign keys' }
// Section names returned by the backend for each statement.
export const SECTION_LABEL = { ...CATEGORY_LABEL, fk_tags: 'Foreign keys (tags)', fk_constraints: 'Foreign keys (constraints)',
  geo: 'Geo tags', metric_views: 'Metric views' }

function fmtTime(t) {
  if (!t) return ''
  try { return new Date(t).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' }) } catch { return '' }
}

function scopeLabel(meta) {
  if (!meta) return ''
  const types = meta.types || (meta.category ? [meta.category] : [])
  const cat = types.map(t => CATEGORY_LABEL[t] || t).join(', ') || 'Nothing selected'
  const n = meta.tableCount
  return [cat, `${n} table${n === 1 ? '' : 's'}`, meta.target ? `target ${meta.target}` : null].filter(Boolean).join(' · ')
}

// A labelled output area, in the style of a notebook cell's separate output sections:
// a title says which action produced it, with when and for what scope.
export function OutputPanel({ title, subtitle, meta, at, stale, tone = 'neutral', right, children }) {
  const border = { neutral: 'border-slate-200 dark:border-dbx-navy-400/30', ok: 'border-emerald-200 dark:border-emerald-800/50',
    warn: 'border-amber-200 dark:border-amber-800/50', error: 'border-red-200 dark:border-red-800/50' }[tone]
  return (
    <section className={`rounded-lg border ${border} overflow-hidden`} aria-label={title}>
      <header className="flex flex-wrap items-center justify-between gap-2 px-3 py-2 bg-dbx-oat-light dark:bg-dbx-navy-500/60 border-b border-inherit">
        <div className="min-w-0">
          <span className="text-xs font-semibold uppercase tracking-wide text-slate-600 dark:text-slate-300">{title}</span>
          {subtitle && <span className="ml-2 text-xs text-slate-500 dark:text-slate-400">{subtitle}</span>}
          <div className="text-[11px] text-slate-400 dark:text-slate-500">
            {[scopeLabel(meta), at ? `at ${fmtTime(at)}` : null].filter(Boolean).join(' · ')}
          </div>
        </div>
        {right}
      </header>
      {stale && (
        <div className="px-3 py-1.5 text-xs bg-amber-50 dark:bg-amber-900/20 text-amber-800 dark:text-amber-200">
          Out of date: the type, tables or tag keys have changed since this was produced.
        </div>
      )}
      <div className="p-3 space-y-2">{children}</div>
    </section>
  )
}

const OUTCOME_TAG = {
  skipped: { label: 'would be skipped: existing comment kept', cls: 'bg-slate-200 text-slate-600 dark:bg-dbx-navy-400/40 dark:text-slate-300' },
  blocked: { label: 'would be skipped: certified', cls: 'bg-emerald-100 text-emerald-700 dark:bg-emerald-900/40 dark:text-emerald-300' },
}

// Output of "Generate DDL": the SQL that apply would run, nothing written yet. Skips are
// worked out from UC state cached when the preview was generated, so toggling the
// checkboxes re-renders this without another request. Apply re-checks UC live.
export function DdlPreviewPanel({ preview, skipExisting, blockCertified, stale }) {
  const [copied, setCopied] = useState(false)
  if (!preview) return null
  const { rows, counts } = previewRows(preview.statements, preview.statementInfo, skipExisting, blockCertified)
  const sections = preview.statementSections || []
  const toRun = rows.filter(r => r.outcome === 'apply').map(r => r.statement)
  const download = () => {
    const blob = new Blob([preview.sql || toRun.join('\n')], { type: 'text/sql' })
    const a = document.createElement('a')
    a.href = URL.createObjectURL(blob); a.download = `ddl_${new Date().toISOString().slice(0, 19).replace(/[:T]/g, '')}.sql`
    a.click(); URL.revokeObjectURL(a.href)
  }
  const copy = () => {
    navigator.clipboard.writeText(toRun.join('\n'))
    setCopied(true); setTimeout(() => setCopied(false), 1500)
  }
  const summary = rows.length === 0
    ? 'no statements'
    : [`${counts.apply} to run`, counts.skipped ? `${counts.skipped} kept (existing comment)` : null,
       counts.blocked ? `${counts.blocked} certified` : null].filter(Boolean).join(' · ')
  return (
    <OutputPanel title="SQL preview" subtitle="not applied" meta={preview.meta} at={preview.generatedAt} stale={stale}
      right={
        <div className="flex items-center gap-3">
          <span className="text-xs text-slate-500 dark:text-slate-400">{summary}</span>
          {rows.length > 0 && (
            <button onClick={download} className="px-2 py-1 bg-white dark:bg-dbx-navy-500 border border-slate-200 dark:border-dbx-navy-400/30 rounded text-xs text-slate-700 dark:text-slate-200 hover:bg-dbx-oat dark:hover:bg-dbx-navy-400"
              title="Downloads the full generated script, grouped by type (all statements, including ones that would be skipped)">
              Download .sql
            </button>
          )}
          {toRun.length > 0 && (
            <button onClick={copy} className="px-2 py-1 bg-white dark:bg-dbx-navy-500 border border-slate-200 dark:border-dbx-navy-400/30 rounded text-xs text-slate-700 dark:text-slate-200 hover:bg-dbx-oat dark:hover:bg-dbx-navy-400"
              title="Copies only the statements that would run with the current settings">
              {copied ? 'Copied' : `Copy ${toRun.length} statement${toRun.length === 1 ? '' : 's'}`}
            </button>
          )}
        </div>
      }>
      {preview.ucCheckError && (
        <p className="text-xs text-amber-700 dark:text-amber-300">
          Couldn't check existing comments in Unity Catalog, so nothing is marked as skipped. Apply still checks before writing.
        </p>
      )}
      {!preview.ucCheckError && preview.ucCheckedAt && (counts.skipped > 0 || counts.blocked > 0) && (
        <p className="text-[11px] text-slate-500 dark:text-slate-400">
          Existing comments and certification as of {fmtTime(preview.ucCheckedAt)}. Apply re-checks them right before writing.
        </p>
      )}
      {rows.length === 0
        ? <pre className="text-xs text-slate-500 dark:text-slate-400 whitespace-pre-wrap">{preview.sql || '-- No DDL generated'}</pre>
        : (
          <div className="text-xs font-mono bg-dbx-oat dark:bg-dbx-navy-600 border border-slate-200 dark:border-dbx-navy-400/30 rounded-lg p-3 overflow-auto max-h-64 space-y-0.5">
            {rows.map((r, i) => (
              <React.Fragment key={i}>
              {sections[i] && sections[i] !== sections[i - 1] && (
                <div className={`font-sans text-[11px] font-semibold uppercase tracking-wide text-slate-500 dark:text-slate-400 ${i > 0 ? 'pt-2' : ''}`}>
                  {SECTION_LABEL[sections[i]] || sections[i]} · {sections.filter(x => x === sections[i]).length}
                </div>
              )}
              <div className={`whitespace-pre-wrap break-words ${r.outcome === 'apply' ? 'text-slate-800 dark:text-slate-200' : 'text-slate-400 dark:text-slate-500 line-through decoration-slate-300'}`}>
                {r.statement}
                {OUTCOME_TAG[r.outcome] && (
                  <span className={`ml-2 inline-block no-underline font-sans text-[10px] px-1.5 py-0.5 rounded ${OUTCOME_TAG[r.outcome].cls}`} style={{ textDecoration: 'none' }}>
                    {OUTCOME_TAG[r.outcome].label}
                  </span>
                )}
              </div>
              </React.Fragment>
            ))}
          </div>
        )}
      {preview.warnings?.length > 0 && preview.warnings.map((w, i) => (
        <p key={i} className="text-xs text-amber-700 dark:text-amber-300">{w}</p>
      ))}
      {preview.volumePath && (
        <p className="text-[11px] text-slate-500 dark:text-slate-400">
          All generated statements saved to <span className="font-mono">{preview.volumePath}</span>
        </p>
      )}
    </OutputPanel>
  )
}

// Long warehouse errors (full message, suggestions, sometimes a stack trace) are cut to the
// first ERROR_PREVIEW_CHARS characters, with a toggle to show the rest.
const ERROR_PREVIEW_CHARS = 200

export function ErrorText({ text, className = '' }) {
  const [open, setOpen] = useState(false)
  const full = String(text ?? '')
  const long = full.length > ERROR_PREVIEW_CHARS
  const shown = !long || open ? full : `${full.slice(0, ERROR_PREVIEW_CHARS).trimEnd()}…`
  return (
    <div className={className}>
      <span className="whitespace-pre-wrap break-words">{shown}</span>
      {long && (
        <button onClick={() => setOpen(v => !v)} aria-expanded={open}
          className="ml-1.5 font-sans text-xs font-medium underline text-red-700 dark:text-red-300 hover:text-red-800 dark:hover:text-red-200">
          {open ? 'Show less' : `Show more (${full.length - ERROR_PREVIEW_CHARS} more characters)`}
        </button>
      )}
    </div>
  )
}

const LOG_ICON = { applied: '✓', skipped: '↷', blocked: '🛡', error: '✕' }
const LOG_LABEL = { applied: 'applied', skipped: 'kept existing', blocked: 'certified, skipped', error: 'error' }
const LOG_CLS = { applied: 'text-emerald-700 dark:text-emerald-300', skipped: 'text-slate-500 dark:text-slate-400',
  blocked: 'text-emerald-700 dark:text-emerald-300', error: 'text-red-600 dark:text-red-400' }

// Output of "Generate & Apply DDL": what was written to Unity Catalog. Summary counts up
// front, errors always visible, and the full per-statement log behind "Show log".
export function ApplyResultsPanel({ result, certifiedPolicy, stale }) {
  const [showLog, setShowLog] = useState(false)
  if (!result) return null
  if (result.running) {
    const pct = result.total ? Math.min(100, Math.round((result.done / result.total) * 100)) : 0
    return (
      <OutputPanel title="Apply in progress" subtitle="writing to Unity Catalog" meta={result.meta} at={result.appliedAt} stale={stale}>
        <div role="status" aria-live="polite" className="space-y-1.5">
          <div className="flex items-center justify-between text-xs text-slate-600 dark:text-slate-300">
            <span className="flex items-center gap-2">
              <span className="inline-block w-2 h-2 bg-blue-500 rounded-full animate-pulse" />
              Applying… {result.done} of {result.total} statement{result.total === 1 ? '' : 's'}
            </span>
            <span className="font-mono">{pct}%</span>
          </div>
          <div className="h-1.5 bg-slate-200 dark:bg-dbx-navy-400/40 rounded-full overflow-hidden">
            <div className="h-full bg-dbx-teal transition-all duration-500" style={{ width: `${pct}%` }} />
          </div>
          {(result.skippedCount > 0 || result.blockedCount > 0) && (
            <p className="text-[11px] text-slate-500 dark:text-slate-400">
              {[result.skippedCount ? `${result.skippedCount} kept (existing comment)` : null,
                result.blockedCount ? `${result.blockedCount} certified, skipped` : null].filter(Boolean).join(' · ')}
            </p>
          )}
          <p className="text-[11px] text-slate-500 dark:text-slate-400">
            Large applies can take several minutes (one statement per column). You can keep using the page.
          </p>
        </div>
      </OutputPanel>
    )
  }
  if (result.detail) {
    return (
      <OutputPanel title="Apply results" subtitle="did not finish" meta={result.meta} at={result.appliedAt} tone="error" stale={stale}>
        <ErrorText text={result.detail} className="text-sm text-red-600 dark:text-red-400" />
        <p className="text-[11px] text-slate-500 dark:text-slate-400">
          Some statements may already have been written. Check the table in Catalog Explorer, or generate the preview again to see the current state.
        </p>
      </OutputPanel>
    )
  }
  const log = result.log || []
  const counts = log.length ? applySummary(log) : {
    applied: result.applied || 0, skipped: result.skipped?.length || 0,
    blocked: result.blocked?.length || 0, error: result.errors?.length || 0,
  }
  const tone = counts.error ? 'warn' : 'ok'
  const chip = (n, label, cls) => (
    <span className={`inline-flex items-center gap-1 text-xs px-2 py-0.5 rounded-full ${cls}`}>{n} {label}</span>
  )
  return (
    <OutputPanel title="Apply results" subtitle="written to Unity Catalog" meta={result.meta} at={result.appliedAt} tone={tone} stale={stale}
      right={log.length > 0 && (
        <button onClick={() => setShowLog(v => !v)} className="text-xs font-medium text-dbx-teal hover:text-dbx-teal/80" aria-expanded={showLog}>
          {showLog ? 'Hide log' : `Show log (${log.length})`}
        </button>
      )}>
      <div className="flex flex-wrap gap-2">
        {chip(counts.applied, 'applied', 'bg-emerald-50 text-emerald-700 dark:bg-emerald-900/30 dark:text-emerald-300')}
        {chip(counts.skipped, 'kept existing', 'bg-slate-100 text-slate-600 dark:bg-dbx-navy-400/30 dark:text-slate-300')}
        {chip(counts.blocked, 'certified skipped', 'bg-emerald-50 text-emerald-700 dark:bg-emerald-900/30 dark:text-emerald-300')}
        {chip(counts.error, counts.error === 1 ? 'error' : 'errors', counts.error ? 'bg-red-50 text-red-700 dark:bg-red-900/30 dark:text-red-300' : 'bg-slate-100 text-slate-500 dark:bg-dbx-navy-400/30 dark:text-slate-400')}
      </div>
      {(() => {
        const bySection = {}
        for (const e of log) if (e.section) {
          const b = (bySection[e.section] ||= { applied: 0, skipped: 0, blocked: 0, error: 0 })
          if (e.outcome in b) b[e.outcome] += 1
        }
        const names = Object.keys(bySection)
        if (names.length < 2) return null
        return (
          <table className="text-xs">
            <tbody>
              {names.map(n => (
                <tr key={n}>
                  <td className="pr-4 py-0.5 font-medium text-slate-600 dark:text-slate-300">{SECTION_LABEL[n] || n}</td>
                  <td className="pr-3 text-emerald-700 dark:text-emerald-300">{bySection[n].applied} applied</td>
                  <td className="pr-3 text-slate-500 dark:text-slate-400">{bySection[n].skipped} kept</td>
                  <td className="pr-3 text-emerald-700 dark:text-emerald-300">{bySection[n].blocked} certified</td>
                  <td className={bySection[n].error ? 'text-red-600 dark:text-red-400' : 'text-slate-400'}>{bySection[n].error} errors</td>
                </tr>
              ))}
            </tbody>
          </table>
        )
      })()}
      {counts.blocked > 0 && certifiedPolicy === 'warn' && (
        <p className="text-xs text-emerald-700 dark:text-emerald-300">Uncheck “Skip applying to certified assets” to overwrite certified comments/tags.</p>
      )}
      {result.errors?.map((e, i) => (
        <div key={i} className="text-xs bg-red-50 dark:bg-red-900/20 border border-red-200 dark:border-red-800/50 rounded p-2">
          <p className="text-red-700 dark:text-red-300 font-mono truncate" title={e.statement}>{e.statement}</p>
          <ErrorText text={e.error} className="text-red-600 dark:text-red-400 mt-1" />
          {e.governed_tag && <p className="text-amber-700 dark:text-amber-300 mt-1 font-medium">{e.hint}</p>}
        </div>
      ))}
      {result.warnings?.map((w, i) => <p key={i} className="text-xs text-amber-700 dark:text-amber-300">{w}</p>)}
      {showLog && (
        <div className="text-xs border border-slate-200 dark:border-dbx-navy-400/30 rounded-lg overflow-auto max-h-72">
          <table className="w-full">
            <thead className="sticky top-0 bg-dbx-oat-light dark:bg-dbx-navy-500 text-left text-slate-500 dark:text-slate-400">
              <tr><th className="px-2 py-1 font-medium">Outcome</th>{log.some(e => e.section) && <th className="px-2 py-1 font-medium">Type</th>}<th className="px-2 py-1 font-medium">Object</th><th className="px-2 py-1 font-medium">Statement</th></tr>
            </thead>
            <tbody>
              {log.map((e, i) => (
                <tr key={i} className="border-t border-slate-100 dark:border-dbx-navy-400/20 align-top">
                  <td className={`px-2 py-1 whitespace-nowrap ${LOG_CLS[e.outcome] || ''}`}>{LOG_ICON[e.outcome]} {LOG_LABEL[e.outcome] || e.outcome}</td>
                  {log.some(x => x.section) && <td className="px-2 py-1 whitespace-nowrap text-slate-500 dark:text-slate-400">{SECTION_LABEL[e.section] || e.section || ''}</td>}
                  <td className="px-2 py-1 font-mono whitespace-nowrap text-slate-600 dark:text-slate-300">{e.object || '—'}</td>
                  <td className="px-2 py-1 font-mono text-slate-700 dark:text-slate-200 break-all">
                    {e.statement}
                    {e.error && <ErrorText text={e.error} className="text-red-600 dark:text-red-400 font-sans mt-0.5" />}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
          {result.logOmitted > 0 && (
            <p className="px-2 py-1 text-slate-500 dark:text-slate-400">…and {result.logOmitted} more statement(s) not shown.</p>
          )}
        </div>
      )}
    </OutputPanel>
  )
}
