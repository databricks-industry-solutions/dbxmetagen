// Active Deployment (which output schema this tab works on) + the shared API fetch adapter.
//
// The choice is per browser TAB (sessionStorage), seeded from the user's last choice
// (localStorage), then the server's registry default ('' = let the server decide).
// It picks which output you're working on; it is NOT an access control.

const SESSION_KEY = 'dbxmetagen_deployment'
const LAST_KEY = 'dbxmetagen_last_deployment'
export const DEPLOYMENT_HEADER = 'X-Dbxmetagen-Deployment'

function _readInitial() {
  try {
    const s = sessionStorage.getItem(SESSION_KEY)
    if (s !== null) return s
    const last = localStorage.getItem(LAST_KEY) || ''
    sessionStorage.setItem(SESSION_KEY, last)
    return last
  } catch { return '' }
}

let _active = _readInitial()
let _generation = 0
let _controller = typeof AbortController !== 'undefined' ? new AbortController() : null
const _listeners = new Set()

export function getActiveDeployment() { return _active }
export function deploymentGeneration() { return _generation }

export function setActiveDeployment(id) {
  const next = id || ''
  if (next === _active) return
  _active = next
  _generation += 1
  try { sessionStorage.setItem(SESSION_KEY, next); localStorage.setItem(LAST_KEY, next) } catch {}
  // Abort everything in flight for the previous Deployment.
  try { _controller?.abort() } catch {}
  _controller = typeof AbortController !== 'undefined' ? new AbortController() : null
  _listeners.forEach(fn => { try { fn(next) } catch {} })
}

export function onDeploymentChange(fn) {
  _listeners.add(fn)
  return () => _listeners.delete(fn)
}

function _isApi(url) {
  const u = typeof url === 'string' ? url : (url && url.url) || ''
  return u.startsWith('/api') || u.startsWith(`${window.location.origin}/api`)
}

function _mergeSignals(a, b) {
  if (!a) return b
  if (!b) return a
  if (typeof AbortSignal !== 'undefined' && AbortSignal.any) return AbortSignal.any([a, b])
  return a
}

/** Append ?deployment_id= for URLs used outside fetch (downloads, <img>, EventSource). */
export function withDeployment(url) {
  if (!_active || !_isApi(url)) return url
  const sep = url.includes('?') ? '&' : '?'
  return `${url}${sep}deployment_id=${encodeURIComponent(_active)}`
}

/**
 * fetch() for the app API: adds the Deployment header, aborts on Deployment switch, and drops
 * any response that arrives after a switch (it belongs to the previous output schema).
 */
export async function apiFetch(url, options = {}) {
  if (!_isApi(url)) return fetch(url, options)
  const gen = _generation
  const headers = new Headers(options.headers || {})
  if (_active) headers.set(DEPLOYMENT_HEADER, _active)
  const signal = _mergeSignals(options.signal, _controller ? _controller.signal : null)
  const res = await fetch(url, { ...options, headers, ...(signal ? { signal } : {}) })
  if (gen !== _generation) {
    throw new DOMException('Response belongs to a previous Deployment', 'AbortError')
  }
  // The stored Deployment was deactivated or deleted: fall back to the default and reload,
  // instead of failing every request in this tab.
  if (res.status === 400 && _active && res.headers?.get?.('X-Dbxmetagen-Deployment-Error') === 'unknown') {
    setActiveDeployment('')
    if (typeof window !== 'undefined' && window.location && typeof window.location.reload === 'function') {
      window.location.reload()
    }
  }
  return res
}
