import { apiFetch } from './deployment'
import React, { useState, useEffect, useRef } from 'react'
import { ViewModeContext } from './hooks/useViewMode'
import { CertifiedApplyPolicyContext } from './hooks/useCertifiedApplyPolicy'

// Global fetch interceptor: detect expired Databricks Apps OAuth sessions.
// When the session cookie expires, the proxy redirects to a login page --
// fetch follows the redirect and returns 200 + text/html instead of JSON.
const _originalFetch = window.fetch
window.fetch = async (...args) => {
  const res = await _originalFetch(...args)
  const ct = res.headers.get('content-type') || ''
  if (res.status === 401) {
    window.dispatchEvent(new Event('session-expired'))
  } else if (res.status === 403 && !ct.includes('application/json')) {
    window.dispatchEvent(new Event('session-expired'))
  } else if (res.ok) {
    const url = typeof args[0] === 'string' ? args[0] : args[0]?.url || ''
    if (url.startsWith('/api/') && ct.includes('text/html')) {
      window.dispatchEvent(new Event('session-expired'))
    }
  }
  return res
}

import { cachedFetchObj, invalidateCache, TTL } from './apiCache'
import { Joyride, STATUS } from 'react-joyride'
import AgentChat from './components/AgentChat'
import BatchJobs from './components/BatchJobs'
import RunIssueNotifications from './components/RunIssueNotifications'
import MetadataReview from './components/MetadataReview'
import EntityBrowser from './components/EntityBrowser'
import SemanticLayer from './components/SemanticLayer'
import GenieBuilder from './components/GenieBuilder'
import AnalystChat from './components/AnalystChat'
import CustomerContext from './components/CustomerContext'
import OntologyBuilder from './components/OntologyBuilder'
import SyncOps from './components/SyncOps'
import GettingStarted from './components/GettingStarted'
import Home from './components/Home'
import UCPages from './components/UCPages'
import DeploymentSwitcher from './components/DeploymentSwitcher'
import Deployments from './components/Deployments'
const COMPONENTS = {
  home: Home,
  guide: GettingStarted,
  agent: AgentChat, jobs: BatchJobs, metadata: MetadataReview,
  entities: EntityBrowser, semantic: SemanticLayer, genie: GenieBuilder,
  analyst: AnalystChat, context: CustomerContext, ontologyBuilder: OntologyBuilder,
  syncops: SyncOps, pages: UCPages, deployments: Deployments,
}

const NAV_CAT_COLORS = {
  Design: 'text-dbx-lava',
  Review: 'text-dbx-sky dark:text-dbx-sky',
  Explore: 'text-dbx-violet dark:text-dbx-violet',
}

const TAB_ACCENT = {
  guide: 'border-t-dbx-lava',
  jobs: 'border-t-dbx-lava', semantic: 'border-t-dbx-lava', genie: 'border-t-dbx-lava', context: 'border-t-dbx-lava', ontologyBuilder: 'border-t-dbx-lava',
  metadata: 'border-t-dbx-sky', entities: 'border-t-dbx-sky',
  agent: 'border-t-dbx-teal',
}

// Primary nav mirrors the core flow: Home + generate → review/apply, plus the
// semantic-layer outcome. Review & Apply is primary (not buried in More) so the
// generate → review → apply path is discoverable end-to-end.
const PRIMARY_NAV = [
  { id: 'home',     label: 'Home' },
  { id: 'jobs',     label: 'Generate Metadata' },
  { id: 'metadata', label: 'Review & Apply' },
  { id: 'semantic', label: 'Semantic Layer' },
]

// Everything else — exploration and the deeper build tools — lives under one
// "More" menu so it doesn't compete with the primary paths.
// Coverage is folded into Review & Apply (not a standalone destination).
const MORE_NAV = {
  category: 'More',
  items: [
    { id: 'agent', label: 'Explore / Agent', desc: 'Chat, graph explorer, and semantic search' },
    { id: 'genie', label: 'Build Genie Space', desc: 'Build natural-language SQL spaces' },
    { id: 'entities', label: 'Entity Browser', desc: 'Entity-first navigation with conformance view' },
    { id: 'ontologyBuilder', label: 'Build Ontology', desc: 'Visual entity, relationship, and property editor' },
    { id: 'syncops', label: 'Sync & Ops', desc: 'Rebuild graph/index, sync to Lakebase, set up MCP' },
    { id: 'deployments', label: 'Deployments', desc: 'Source tables + ontology + output schema, set once and launched by name' },
    // 'guide' intentionally omitted from More — reachable via the header "?" button.
  ],
}

// Opt-in tools appended to "More" only when /api/config enables them (default-off features
// must not add nav noise for deployments that never turned them on).
const PAGES_NAV_ITEM = { id: 'pages', label: 'Generate UC Pages', desc: 'Draft and publish Unity Catalog Pages from a prompt + your metadata', beta: true }

// Interactive tour (react-joyride) is hidden until it's polished; re-enable by
// flipping this flag. Roadmapped in docs/CONSOLIDATED_ROADMAP.md.
const TOUR_ENABLED = false

export async function safeFetch(url, options) {
  try {
    const res = await apiFetch(url, options)
    if (!res.ok) {
      const body = await res.text().catch(() => '')
      let msg = `Error ${res.status}`
      try { const j = JSON.parse(body); if (j.detail) msg = j.detail } catch {}
      return { data: null, error: msg }
    }
    const data = await res.json()
    return { data, error: null }
  } catch (e) { return { data: null, error: e.message } }
}

export async function safeFetchObj(url, options) {
  try {
    const res = await apiFetch(url, options)
    if (!res.ok) {
      const body = await res.text().catch(() => '')
      let msg = `Error ${res.status}`
      try { const j = JSON.parse(body); if (j.detail) msg = j.detail } catch {}
      return { data: null, error: msg }
    }
    return { data: await res.json(), error: null }
  } catch (e) { return { data: null, error: e.message } }
}

export function PrereqBanner({ show, message, actionLabel, onAction }) {
  if (!show) return null
  return (
    <div className="rounded-xl border border-amber-200 dark:border-amber-700/40 bg-amber-50/80 dark:bg-amber-900/15 px-4 py-3 text-sm flex items-center gap-3 animate-slide-up mb-4">
      <svg className="w-4 h-4 text-amber-500 shrink-0" fill="none" viewBox="0 0 24 24" stroke="currentColor">
        <path strokeLinecap="round" strokeLinejoin="round" strokeWidth={2} d="M13 16h-1v-4h-1m1-4h.01M21 12a9 9 0 11-18 0 9 9 0 0118 0z" />
      </svg>
      <span className="text-slate-600 dark:text-slate-300">{message}</span>
      {actionLabel && onAction && (
        <button onClick={onAction} className="shrink-0 text-xs font-semibold text-dbx-lava hover:underline">{actionLabel}</button>
      )}
    </div>
  )
}

export function ErrorBanner({ error, onDismiss }) {
  if (!error) return null
  return (
    <div className="card border-l-4 border-l-red-500 px-4 py-3 text-sm animate-slide-up flex justify-between items-start">
      <div>
        <span className="font-medium text-red-600 dark:text-red-400">Error:</span>{' '}
        <span className="text-slate-600 dark:text-slate-300">{error}</span>
      </div>
      {onDismiss && <button onClick={onDismiss} className="text-slate-400 hover:text-slate-600 ml-2">&times;</button>}
    </div>
  )
}

const TOUR_STEPS = [
  {
    target: '[data-tour="auth-badge"]',
    content: 'Check your connection status here. Green = catalog and schema access confirmed. Amber = OBO token issue. Red = missing permissions. Click to see details.',
    disableBeacon: true,
  },
  {
    target: '[data-tour="nav-more"]',
    content: 'Every other tool -- Review & Apply, the agent, Genie, entity browser, and ontology builder -- lives under "More". The two main paths (Generate Metadata, Semantic Layer) are always one click to the left.',
  },
  {
    target: '[data-tour="header-guide"]',
    content: 'Come back to this Getting Started page any time from here.',
  },
]

function NavDropdown({ cat, activeTab, onSelect, dataTour }) {
  const [open, setOpen] = useState(false)
  const ref = useRef(null)
  const activeItem = cat.items.find(i => i.id === activeTab)
  const catColor = NAV_CAT_COLORS[cat.category] || 'text-slate-500'

  useEffect(() => {
    if (!open) return
    const handler = (e) => { if (ref.current && !ref.current.contains(e.target)) setOpen(false) }
    document.addEventListener('mousedown', handler)
    return () => document.removeEventListener('mousedown', handler)
  }, [open])

  return (
    <div ref={ref} className="relative" data-tour={dataTour}>
      <button onClick={() => setOpen(!open)}
        className={`flex items-center gap-1.5 px-3.5 py-1.5 rounded-lg text-sm font-medium transition-all duration-200 whitespace-nowrap ${
          activeItem
            ? 'bg-white dark:bg-dbx-navy-500 text-dbx-lava shadow-sm'
            : 'text-slate-600 dark:text-slate-400 hover:text-dbx-navy dark:hover:text-slate-200 hover:bg-white/60 dark:hover:bg-dbx-navy-500/50'
        }`}>
        <span className={`text-[10px] font-semibold uppercase tracking-wider ${catColor}`}>{cat.category}</span>
        {cat.beta && <span className="ml-1 px-1 py-0.5 text-[8px] font-bold uppercase tracking-wider bg-amber-100 text-amber-700 dark:bg-amber-900/40 dark:text-amber-300 rounded">Beta</span>}
        {activeItem && <span className="text-slate-400 dark:text-slate-500 mx-0.5">/</span>}
        {activeItem && <span>{activeItem.label}{activeItem.beta && <span className="ml-1 px-1 py-0.5 text-[8px] font-bold uppercase tracking-wider bg-amber-100 text-amber-700 dark:bg-amber-900/40 dark:text-amber-300 rounded">Beta</span>}</span>}
        <svg className={`w-3 h-3 transition-transform duration-200 ${open ? 'rotate-180' : ''}`} fill="none" viewBox="0 0 24 24" stroke="currentColor">
          <path strokeLinecap="round" strokeLinejoin="round" strokeWidth={2} d="M19 9l-7 7-7-7" />
        </svg>
      </button>
      {open && (
        <div className="absolute top-full left-0 mt-1 bg-white dark:bg-dbx-navy-600 rounded-xl shadow-elevated border border-slate-200/80 dark:border-dbx-navy-400/30 py-1.5 min-w-[220px] z-50 animate-slide-up">
          {cat.items.map(item => (
            <button key={item.id}
              onClick={() => { onSelect(item.id); setOpen(false) }}
              className={`w-full text-left px-4 py-2.5 transition-colors ${
                activeTab === item.id
                  ? 'bg-dbx-oat-light dark:bg-dbx-navy-500/60 text-dbx-lava'
                  : 'text-slate-700 dark:text-slate-300 hover:bg-dbx-oat-light/60 dark:hover:bg-dbx-navy-500/40'
              }`}>
              <span className="text-sm font-medium block">{item.label}{item.beta && <span className="ml-1.5 px-1 py-0.5 text-[8px] font-bold uppercase tracking-wider bg-amber-100 text-amber-700 dark:bg-amber-900/40 dark:text-amber-300 rounded align-middle">Beta</span>}</span>
              <span className="text-xs text-slate-400 dark:text-slate-500">{item.desc}</span>
            </button>
          ))}
        </div>
      )}
    </div>
  )
}

class TabErrorBoundary extends React.Component {
  state = { error: null }
  static getDerivedStateFromError(error) { return { error } }
  componentDidCatch(err, info) {
    console.error('TabErrorBoundary caught:', err, info)
    if (err?.message?.includes('dynamically imported module') || err?.message?.includes('Loading chunk')) {
      window.dispatchEvent(new Event('session-expired'))
    }
  }
  render() {
    if (this.state.error) {
      return (
        <div className="card border-l-4 border-l-red-500 p-6 m-4">
          <h3 className="text-lg font-semibold text-red-600 dark:text-red-400 mb-2">Something went wrong</h3>
          <p className="text-sm text-slate-600 dark:text-slate-300 mb-4">
            {this.state.error?.message || 'An unexpected error occurred.'}
            {' '}This may be a permissions issue -- check that the app service principal has access to Unity Catalog.
          </p>
          <button onClick={() => this.setState({ error: null })}
            className="btn-primary btn-sm">Try again</button>
        </div>
      )
    }
    return this.props.children
  }
}

const VALID_TABS = new Set(Object.keys(COMPONENTS))
const readHash = () => { const h = window.location.hash.replace('#', ''); return VALID_TABS.has(h) ? h : 'home' }

// Tabs available in simplified view: the core generate -> review/apply flow, plus
// home and the guide (reachable via the header "?"). Advanced surfaces are hidden.
// 'context' has no PRIMARY_NAV entry (it lives in the advanced-only "More" menu), so
// including it here does not add a nav tab -- it only lets the Customer Context link in
// the Generate form reach the tab instead of being bounced back to jobs by the guard below.
const SIMPLIFIED_TABS = new Set(['home', 'jobs', 'metadata', 'guide', 'context'])

// Gear icon settings menu (top-right). Currently hosts the view-mode toggle; the
// natural home for future app-level settings.
function SettingsMenu({ simplified, onChange }) {
  const [open, setOpen] = useState(false)
  return (
    <div className="relative">
      <button onClick={() => setOpen(o => !o)}
        className="w-8 h-8 flex items-center justify-center rounded-lg bg-white/10 backdrop-blur-sm border border-white/10 text-dbx-oat/80 hover:text-white hover:bg-white/20 transition-all"
        title="Settings" aria-label="Settings" aria-expanded={open}>
        <svg className="w-4 h-4" fill="none" viewBox="0 0 24 24" stroke="currentColor">
          <path strokeLinecap="round" strokeLinejoin="round" strokeWidth={2} d="M10.325 4.317c.426-1.756 2.924-1.756 3.35 0a1.724 1.724 0 002.573 1.066c1.543-.94 3.31.826 2.37 2.37a1.724 1.724 0 001.065 2.572c1.756.426 1.756 2.924 0 3.35a1.724 1.724 0 00-1.066 2.573c.94 1.543-.826 3.31-2.37 2.37a1.724 1.724 0 00-2.572 1.065c-.426 1.756-2.924 1.756-3.35 0a1.724 1.724 0 00-2.573-1.066c-1.543.94-3.31-.826-2.37-2.37a1.724 1.724 0 00-1.065-2.572c-1.756-.426-1.756-2.924 0-3.35a1.724 1.724 0 001.066-2.573c-.94-1.543.826-3.31 2.37-2.37.996.608 2.296.07 2.572-1.065z" />
          <path strokeLinecap="round" strokeLinejoin="round" strokeWidth={2} d="M15 12a3 3 0 11-6 0 3 3 0 016 0z" />
        </svg>
      </button>
      {open && (
        <div className="absolute right-0 top-full mt-2 w-72 bg-white dark:bg-dbx-navy-600 rounded-xl shadow-elevated border border-slate-200 dark:border-dbx-navy-400/30 p-4 text-xs z-50 space-y-3 animate-slide-up">
          <p className="font-semibold text-slate-700 dark:text-slate-200">Settings</p>
          <div className="space-y-1.5">
            <p className="font-medium text-slate-600 dark:text-slate-300">View</p>
            <div className="inline-flex bg-slate-100 dark:bg-dbx-navy-500 rounded-lg p-0.5">
              <button onClick={() => onChange('simplified')}
                className={`px-2.5 py-1 rounded-md text-xs font-medium transition-all ${simplified ? 'bg-white dark:bg-dbx-navy-400 text-dbx-lava shadow-sm' : 'text-slate-500 dark:text-slate-400'}`}>
                Simplified
              </button>
              <button onClick={() => onChange('advanced')}
                className={`px-2.5 py-1 rounded-md text-xs font-medium transition-all ${!simplified ? 'bg-white dark:bg-dbx-navy-400 text-dbx-lava shadow-sm' : 'text-slate-500 dark:text-slate-400'}`}>
                Advanced
              </button>
            </div>
            <p className="text-[11px] text-slate-400 dark:text-slate-500 leading-snug">
              Simplified hides advanced tools (Semantic Layer, Ontology, Entity Browser, Sync) and trims the Generate form to comments. A display preference, not an access control; remembered on this browser.
            </p>
          </div>
        </div>
      )}
    </div>
  )
}

function AuthStatusBadge() {
  const [auth, setAuth] = useState(null)
  const [expanded, setExpanded] = useState(false)
  useEffect(() => {
    apiFetch('/api/auth/check').then(r => r.ok ? r.json() : null).then(setAuth).catch(() => {})
  }, [])
  if (!auth) return null
  const ok = auth.has_catalog_access && auth.has_schema_access
  const hasWarning = auth.obo_enabled && !auth.obo_token_received
  const color = hasWarning ? 'bg-amber-500/20 text-amber-300 border-amber-400/30'
    : ok ? 'bg-emerald-500/15 text-emerald-300 border-emerald-400/30'
    : 'bg-red-500/20 text-red-300 border-red-400/30'
  const label = auth.user_identity
    ? auth.user_identity.split('@')[0]
    : (auth.obo_enabled ? 'SP fallback' : 'Service principal')
  return (
    <div className="relative" data-tour="auth-badge">
      <button onClick={() => setExpanded(e => !e)}
        className={`flex items-center gap-1.5 px-2.5 py-1 rounded-lg text-[11px] font-medium border ${color} transition-all hover:brightness-125`}
        title={`Running as: ${auth.running_as}`}>
        <span className={`w-1.5 h-1.5 rounded-full ${hasWarning ? 'bg-amber-400' : ok ? 'bg-emerald-400' : 'bg-red-400'}`} />
        {label}
      </button>
      {expanded && (
        <div className="absolute right-0 top-full mt-2 w-80 bg-white dark:bg-dbx-navy-600 rounded-xl shadow-elevated border border-slate-200 dark:border-dbx-navy-400/30 p-4 text-xs z-50 space-y-2 animate-slide-up">
          <div className="flex justify-between"><span className="text-slate-500 dark:text-slate-400">Running as</span><span className="font-medium text-slate-700 dark:text-slate-200">{auth.running_as}</span></div>
          {auth.user_identity && <div className="flex justify-between"><span className="text-slate-500 dark:text-slate-400">User</span><span className="font-medium text-slate-700 dark:text-slate-200">{auth.user_identity}</span></div>}
          <div className="flex justify-between"><span className="text-slate-500 dark:text-slate-400">OBO enabled</span><span className={auth.obo_enabled ? 'text-emerald-600 dark:text-emerald-400' : 'text-slate-500'}>{auth.obo_enabled ? 'Yes' : 'No'}</span></div>
          {auth.obo_enabled && <div className="flex justify-between"><span className="text-slate-500 dark:text-slate-400">OBO token received</span><span className={auth.obo_token_received ? 'text-emerald-600 dark:text-emerald-400' : 'text-amber-600 dark:text-amber-400'}>{auth.obo_token_received ? 'Yes' : 'No'}</span></div>}
          <div className="flex justify-between"><span className="text-slate-500 dark:text-slate-400">Catalog access</span><span className={auth.has_catalog_access ? 'text-emerald-600 dark:text-emerald-400' : 'text-red-600 dark:text-red-400'}>{auth.has_catalog_access ? 'OK' : 'Failed'}</span></div>
          <div className="flex justify-between"><span className="text-slate-500 dark:text-slate-400">Schema access</span><span className={auth.has_schema_access ? 'text-emerald-600 dark:text-emerald-400' : 'text-red-600 dark:text-red-400'}>{auth.has_schema_access ? 'OK' : 'Failed'}</span></div>
          {auth.identity_error && <p className="text-amber-600 dark:text-amber-400 leading-relaxed">{auth.identity_error}</p>}
          {auth.catalog_error && <p className="text-red-600 dark:text-red-400 leading-relaxed">Catalog: {auth.catalog_error}</p>}
          {auth.schema_error && <p className="text-red-600 dark:text-red-400 leading-relaxed">Schema: {auth.schema_error}</p>}
        </div>
      )}
    </div>
  )
}

export default function App() {
  const [activeTab, setActiveTab] = useState(() => readHash())
  const [visitedTabs, setVisitedTabs] = useState(new Set([activeTab]))
  const [runTour, setRunTour] = useState(false)
  const [sessionExpired, setSessionExpired] = useState(false)
  const [pipelineStats, setPipelineStats] = useState(null)
  const [appMeta, setAppMeta] = useState({ displayName: '', version: '' })
  // Certified-asset apply policy (#247); deployment-wide, from /api/config.
  const [certifiedApplyPolicy, setCertifiedApplyPolicy] = useState('warn')
  const [configErrors, setConfigErrors] = useState([])
  const [pagesEnabled, setPagesEnabled] = useState(false)
  const moreNav = pagesEnabled ? { ...MORE_NAV, items: [...MORE_NAV.items, PAGES_NAV_ITEM] } : MORE_NAV
  const [dark, setDark] = useState(() => {
    if (typeof window !== 'undefined') {
      const saved = localStorage.getItem('dbxmetagen-dark')
      if (saved !== null) return saved === 'true'
      return window.matchMedia('(prefers-color-scheme: dark)').matches
    }
    return false
  })
  // View mode (#246). null = not yet resolved: use the user's saved choice if any,
  // else fall back to the backend default once /api/config loads, else 'advanced'.
  const [viewMode, setViewModeState] = useState(() => {
    try { const v = localStorage.getItem('dbxmetagen_viewMode'); if (v === 'simplified' || v === 'advanced') return v } catch {}
    return null
  })
  const setViewMode = (v) => {
    const mode = v === 'simplified' ? 'simplified' : 'advanced'
    setViewModeState(mode)
    try { localStorage.setItem('dbxmetagen_viewMode', mode) } catch {}
  }
  const simplified = (viewMode || 'advanced') === 'simplified'

  useEffect(() => {
    setVisitedTabs(prev => {
      if (prev.has(activeTab)) return prev
      const next = new Set(prev)
      next.add(activeTab)
      return next
    })
    if (window.location.hash !== `#${activeTab}`) window.history.pushState(null, '', `#${activeTab}`)
  }, [activeTab])

  useEffect(() => {
    const onHash = () => { const t = readHash(); if (t !== activeTab) setActiveTab(t) }
    window.addEventListener('hashchange', onHash)
    return () => window.removeEventListener('hashchange', onHash)
  }, [activeTab])

  useEffect(() => {
    if (activeTab !== 'guide') {
      try { localStorage.setItem('dbxmetagen_tourSeen', 'true') } catch {}
    }
  }, [activeTab])

  useEffect(() => {
    document.documentElement.classList.toggle('dark', dark)
    localStorage.setItem('dbxmetagen-dark', String(dark))
  }, [dark])

  useEffect(() => {
    cachedFetchObj('/api/config', {}, TTL.CONFIG).then(({ data }) => {
      if (data) {
        setAppMeta({ displayName: data.app_display_name || '', version: data.version || '' })
        setConfigErrors(data.config_valid === false ? (data.config_errors || []) : [])
        // Apply the deploy default only when the user has made no explicit choice.
        setViewModeState(prev => prev ?? (data.default_view_mode === 'simplified' ? 'simplified' : 'advanced'))
        if (['warn', 'block', 'allow'].includes(data.certified_apply_policy)) setCertifiedApplyPolicy(data.certified_apply_policy)
        setPagesEnabled(data.enable_uc_pages === true)
      }
    })
  }, [])

  // In simplified mode, keep the user off advanced-only tabs (e.g. a stale hash or
  // deep link). Fall back to Generate Metadata.
  useEffect(() => {
    if (simplified && !SIMPLIFIED_TABS.has(activeTab)) setActiveTab('jobs')
  }, [simplified, activeTab])

  useEffect(() => {
    cachedFetchObj('/api/coverage/holistic', {}, TTL.DASHBOARD)
      .then(({ data }) => { if (data) setPipelineStats(data) })
  }, [activeTab])

  // Force-refresh the foundation stats (bypassing the cache). Used after the
  // analytics pipeline finishes in the Semantic Layer gate so it unlocks metric
  // view generation without waiting for a tab change or the cache TTL.
  const refreshPipelineStats = React.useCallback(() => {
    invalidateCache('/api/coverage/holistic')
    return cachedFetchObj('/api/coverage/holistic', {}, TTL.DASHBOARD)
      .then(({ data }) => { if (data) setPipelineStats(data) })
  }, [])

  useEffect(() => {
    const h = () => setSessionExpired(true)
    window.addEventListener('session-expired', h)
    return () => window.removeEventListener('session-expired', h)
  }, [])

  return (
    <ViewModeContext.Provider value={{ viewMode: viewMode || 'advanced', simplified, setViewMode }}>
    <CertifiedApplyPolicyContext.Provider value={{ policy: certifiedApplyPolicy }}>
    <div className="min-h-screen bg-dbx-oat-light dark:bg-dbx-navy transition-colors">
      {configErrors.length > 0 && (
        <div className="bg-red-600 text-white px-6 py-3 text-sm">
          <div className="max-w-[90rem] mx-auto">
            <strong>Deployment incomplete —</strong> the app is missing required configuration:
            <ul className="list-disc ml-6 mt-1">
              {configErrors.map((e, i) => <li key={i}>{e}</li>)}
            </ul>
          </div>
        </div>
      )}
      {/* Header */}
      <header className="bg-gradient-to-r from-dbx-navy via-dbx-navy-700 to-dbx-navy-600 px-6 py-4 shadow-md">
        <div className="flex items-center justify-between max-w-[90rem] mx-auto">
          <button
            onClick={() => setActiveTab('home')}
            className="flex items-center gap-3 text-left transition-opacity hover:opacity-80"
            title="Home" aria-label="Go to home">
            <div className="relative">
              <img src="/logo.png" alt="dbxmetagen" className="h-9 w-9" />
              <div className="absolute -bottom-0.5 left-0 right-0 h-0.5 bg-dbx-lava rounded-full" />
            </div>
            <div>
              <h1 className="text-xl font-bold text-white tracking-tight">
                dbxmetagen{appMeta.displayName && <><span className="text-dbx-oat/50 font-normal mx-1.5">:</span><span className="text-dbx-lava font-semibold">{appMeta.displayName}</span></>}
                {appMeta.version && <span className="ml-2 text-xs font-normal text-dbx-oat/40">v{appMeta.version}</span>}
              </h1>
              <p className="text-dbx-oat/60 text-xs mt-0.5">Automated metadata, knowledge graph, and semantic layer for Unity Catalog</p>
            </div>
          </button>
          <div className="flex items-center gap-1.5">
            <DeploymentSwitcher />
            <AuthStatusBadge />
            <button onClick={() => setActiveTab('guide')} data-tour="header-guide"
              className="w-8 h-8 flex items-center justify-center rounded-lg bg-white/10 backdrop-blur-sm border border-white/10 text-dbx-oat/80 hover:text-white hover:bg-white/20 transition-all text-sm font-bold"
              title="Getting Started" aria-label="Getting Started">?</button>
            <SettingsMenu simplified={simplified} onChange={setViewMode} />
            <button onClick={() => setDark(d => !d)}
              className="w-8 h-8 flex items-center justify-center rounded-lg bg-white/10 backdrop-blur-sm border border-white/10 text-dbx-oat/80 hover:text-white hover:bg-white/20 transition-all"
              title={dark ? 'Switch to light mode' : 'Switch to dark mode'}
              aria-label="Toggle dark mode">
              {dark ? (
                <svg className="w-4 h-4" fill="none" viewBox="0 0 24 24" stroke="currentColor">
                  <path strokeLinecap="round" strokeLinejoin="round" strokeWidth={2}
                    d="M12 3v1m0 16v1m8.66-13.66l-.71.71M4.05 19.95l-.71.71M21 12h-1M4 12H3m16.95 7.95l-.71-.71M4.05 4.05l-.71-.71M16 12a4 4 0 11-8 0 4 4 0 018 0z" />
                </svg>
              ) : (
                <svg className="w-4 h-4" fill="none" viewBox="0 0 24 24" stroke="currentColor">
                  <path strokeLinecap="round" strokeLinejoin="round" strokeWidth={2}
                    d="M20.354 15.354A9 9 0 018.646 3.646 9.005 9.005 0 0012 21a9.005 9.005 0 008.354-5.646z" />
                </svg>
              )}
            </button>
          </div>
        </div>
      </header>

      {TOUR_ENABLED && (
        <Joyride
          steps={TOUR_STEPS}
          run={runTour}
          continuous
          showSkipButton
          showProgress
          callback={({ status }) => {
            if ([STATUS.FINISHED, STATUS.SKIPPED].includes(status)) setRunTour(false)
          }}
          styles={{
            options: { primaryColor: '#FF3621', zIndex: 10000 },
            tooltip: { borderRadius: 12, fontSize: 14 },
          }}
        />
      )}

      {/* Navigation */}
      {/* On the home screen the two outcome cards ARE the navigation, so the nav
          bar is hidden to avoid duplicating them. It returns once inside a flow. */}
      {activeTab !== 'home' && (
      <nav className="bg-white/80 dark:bg-dbx-navy-700/90 backdrop-blur-sm border-b border-dbx-oat-dark/50 dark:border-dbx-navy-400/20 shadow-nav sticky top-0 z-40">
        <div className="flex items-center gap-1.5 px-6 py-2 max-w-[90rem] mx-auto">
          {(simplified ? PRIMARY_NAV.filter(i => SIMPLIFIED_TABS.has(i.id)) : PRIMARY_NAV).map(item => (
            <button
              key={item.id}
              onClick={() => setActiveTab(item.id)}
              className={`px-3.5 py-1.5 rounded-lg text-sm font-medium transition-all duration-200 whitespace-nowrap ${
                activeTab === item.id
                  ? 'bg-white dark:bg-dbx-navy-500 text-dbx-lava shadow-sm'
                  : 'text-slate-600 dark:text-slate-400 hover:text-dbx-navy dark:hover:text-slate-200 hover:bg-white/60 dark:hover:bg-dbx-navy-500/50'
              }`}>
              {item.label}
            </button>
          ))}
          {/* Advanced tools live under "More" — hidden entirely in simplified view. */}
          {!simplified && (
            <>
              <div className="w-px h-6 bg-slate-200 dark:bg-dbx-navy-400/40 mx-0.5 flex-shrink-0" />
              <NavDropdown cat={moreNav} activeTab={activeTab} onSelect={setActiveTab} dataTour="nav-more" />
            </>
          )}
        </div>
      </nav>
      )}

      <main className="p-6 max-w-[90rem] mx-auto">
        {Object.entries(COMPONENTS).map(([tabId, Comp]) => {
          if (!visitedTabs.has(tabId)) return null
          const isActive = tabId === activeTab
          return (
            <div key={tabId}
              className={`border-t-2 ${TAB_ACCENT[tabId] || 'border-t-transparent'} pt-4 ${isActive ? 'animate-slide-up' : ''}`}
              style={{ display: isActive ? 'block' : 'none' }}>
              <TabErrorBoundary>
                <Comp onNavigate={setActiveTab} pipelineStats={pipelineStats}
                  onRefreshPipelineStats={refreshPipelineStats}
                  {...(TOUR_ENABLED && tabId === 'guide' ? { onStartTour: () => setRunTour(true) } : {})} />
              </TabErrorBoundary>
            </div>
          )
        })}
      </main>
      <RunIssueNotifications />
      {sessionExpired && (
        <div className="fixed inset-0 z-[9999] bg-black/50 flex items-center justify-center backdrop-blur-sm">
          <div className="card p-8 max-w-md text-center shadow-xl">
            <h2 className="text-lg font-semibold text-slate-800 dark:text-slate-100 mb-2">Session Expired</h2>
            <p className="text-sm text-slate-600 dark:text-slate-300 mb-4">
              Your authentication session has expired. Reload to re-authenticate.
            </p>
            <button onClick={() => window.location.reload()} className="btn-primary">Reload</button>
          </div>
        </div>
      )}
    </div>
    </CertifiedApplyPolicyContext.Provider>
    </ViewModeContext.Provider>
  )
}
