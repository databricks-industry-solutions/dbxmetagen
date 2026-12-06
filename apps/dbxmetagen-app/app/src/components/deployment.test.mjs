// Tests for the Deployment-aware fetch adapter (src/deployment.js).
import { test } from 'node:test'
import assert from 'node:assert/strict'

const mem = () => { const m = new Map(); return { getItem: k => (m.has(k) ? m.get(k) : null), setItem: (k, v) => m.set(k, String(v)) } }
globalThis.sessionStorage = mem()
globalThis.localStorage = mem()
globalThis.window = { location: { origin: 'https://app.example.com' } }
localStorage.setItem('dbxmetagen_last_deployment', 'dep-last')

const calls = []
let release = null
globalThis.fetch = (url, opts) => {
  calls.push({ url, opts })
  if (url === '/api/slow') return new Promise(res => { release = () => res({ ok: true, status: 200 }) })
  return Promise.resolve({ ok: true, status: 200 })
}

const d = await import('../deployment.js')

test('a new tab is seeded from the last choice', () => {
  assert.equal(d.getActiveDeployment(), 'dep-last')
})

test('API calls carry the Deployment header; other URLs are untouched', async () => {
  await d.apiFetch('/api/config')
  assert.equal(calls.at(-1).opts.headers.get(d.DEPLOYMENT_HEADER), 'dep-last')
  await d.apiFetch('https://cdn.example.com/x.js')
  assert.equal(calls.at(-1).opts.headers, undefined)
})

test('a response that arrives after a switch is dropped', async () => {
  const p = d.apiFetch('/api/slow')
  d.setActiveDeployment('dep-b')
  release()
  await assert.rejects(p, e => e.name === 'AbortError')
  assert.equal(sessionStorage.getItem('dbxmetagen_deployment'), 'dep-b')
  assert.equal(localStorage.getItem('dbxmetagen_last_deployment'), 'dep-b')
})

test('switching aborts in-flight requests via the shared signal', async () => {
  await d.apiFetch('/api/config')
  const sig = calls.at(-1).opts.signal
  d.setActiveDeployment('dep-c')
  assert.equal(sig.aborted, true)
})

test('withDeployment adds the query param for non-fetch URLs', () => {
  d.setActiveDeployment('dep d')
  assert.equal(d.withDeployment('/api/export'), '/api/export?deployment_id=dep%20d')
  assert.equal(d.withDeployment('/api/export?x=1'), '/api/export?x=1&deployment_id=dep%20d')
  d.setActiveDeployment('')
  assert.equal(d.withDeployment('/api/export'), '/api/export')
})

test('a stale stored Deployment is cleared when the server rejects it', async () => {
  d.setActiveDeployment('gone')
  let reloaded = false
  globalThis.window.location.reload = () => { reloaded = true }
  const saved = globalThis.fetch
  globalThis.fetch = () => Promise.resolve({ ok: false, status: 400, headers: new Headers({ 'X-Dbxmetagen-Deployment-Error': 'unknown' }) })
  await d.apiFetch('/api/config')
  globalThis.fetch = saved
  assert.equal(d.getActiveDeployment(), '')
  assert.equal(reloaded, true)
})
