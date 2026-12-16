// Plain-node tests for RunIssueNotifications helpers.
//   node src/components/runIssues.test.mjs
import assert from 'node:assert/strict'
import { summarizeIssues, runsToCheck, RECENT_MS } from './runIssues.js'

let passed = 0
function test(name, fn) { fn(); passed++; console.log(`ok - ${name}`) }

const TERMINAL = new Set(['TERMINATED', 'SKIPPED', 'INTERNAL_ERROR'])
const isCore = r => !/analytics_pipeline|ontology/.test(r.job_name || '')
const ctx = (extra = {}) => ({
  seenActive: new Set(), checked: new Set(), dismissed: new Set(),
  isCore, terminal: TERMINAL, initialScan: false, now: 10 * RECENT_MS, ...extra,
})

test('summary covers failed and partial with missing column total', () => {
  const s = summarizeIssues({
    failed: 1, partial: 2,
    issues: [{ kind: 'failed' }, { kind: 'partial', columns_missing: 25 }, { kind: 'partial', columns_missing: 1 }],
  })
  assert.equal(s, '1 table failed, 2 tables partially generated (26 columns missing metadata)')
})

test('summary without column counts', () => {
  assert.equal(summarizeIssues({ failed: 0, partial: 1, issues: [{ kind: 'partial' }] }), '1 table partially generated')
})

test('run seen running then terminal is checked', () => {
  const c = ctx()
  assert.deepEqual(runsToCheck([{ run_id: 1, state: 'RUNNING', job_name: 'metagen' }], c), [])
  const done = { run_id: 1, state: 'TERMINATED', result: 'SUCCESS', job_name: 'metagen' }
  assert.deepEqual(runsToCheck([done], c), [done])
})

test('terminal run never seen running is not checked outside the initial scan', () => {
  assert.deepEqual(runsToCheck([{ run_id: 2, state: 'TERMINATED', job_name: 'metagen' }], ctx()), [])
})

test('initial scan picks recent core runs only', () => {
  const now = 10 * RECENT_MS
  const recent = { run_id: 3, state: 'TERMINATED', job_name: 'metagen', start_time: now - 1000 }
  const old = { run_id: 4, state: 'TERMINATED', job_name: 'metagen', start_time: now - 2 * RECENT_MS }
  const adv = { run_id: 5, state: 'TERMINATED', job_name: 'full_analytics_pipeline', start_time: now - 1000 }
  assert.deepEqual(runsToCheck([recent, old, adv], ctx({ initialScan: true, now })), [recent])
})

test('checked and dismissed runs are skipped', () => {
  const c = ctx({ checked: new Set([6]), dismissed: new Set(['7']) })
  c.seenActive.add(6); c.seenActive.add(7)
  const runs = [6, 7].map(id => ({ run_id: id, state: 'TERMINATED', job_name: 'metagen' }))
  assert.deepEqual(runsToCheck(runs, c), [])
})

console.log(`\n${passed} passed`)
