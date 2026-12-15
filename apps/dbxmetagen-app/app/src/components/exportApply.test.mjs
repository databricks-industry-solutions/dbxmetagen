import { test } from 'node:test'
import assert from 'node:assert/strict'
import { previewOutcome, previewRows, blocksCertified, applySummary } from './exportApply.js'

const info = (o = {}) => ({ object: 'c.s.t.a', kind: 'column_comment', has_existing_comment: true, certified: false, ...o })

test('previewOutcome mirrors the server rule', () => {
  assert.equal(previewOutcome(info(), false, false), 'apply')
  assert.equal(previewOutcome(info(), true, false), 'skipped')
  assert.equal(previewOutcome(info({ has_existing_comment: false }), true, false), 'apply')
  assert.equal(previewOutcome(info({ certified: true }), true, true), 'blocked')
  assert.equal(previewOutcome(info({ kind: 'column_tag' }), true, false), 'apply')
  assert.equal(previewOutcome(null, true, true), 'apply')
  assert.equal(previewOutcome(info({ has_existing_comment: null, certified: null }), true, true), 'apply')
})

test('previewRows recomputes counts from cached state when toggles change', () => {
  const stmts = ['COMMENT a', 'COMMENT b', 'TAG a']
  const infos = [info(), info({ object: 'c.s.t.b', has_existing_comment: false }), info({ kind: 'column_tag' })]
  assert.deepEqual(previewRows(stmts, infos, false, false).counts, { apply: 3, skipped: 0, blocked: 0 })
  assert.deepEqual(previewRows(stmts, infos, true, false).counts, { apply: 2, skipped: 1, blocked: 0 })
  assert.equal(previewRows(stmts, infos, true, false).rows[0].outcome, 'skipped')
})

test('previewRows tolerates a preview without UC state', () => {
  const { rows, counts } = previewRows(['COMMENT a'], undefined, true, true)
  assert.equal(rows[0].outcome, 'apply')
  assert.deepEqual(counts, { apply: 1, skipped: 0, blocked: 0 })
})

test('blocksCertified follows policy and checkbox', () => {
  assert.equal(blocksCertified('block', false), true)
  assert.equal(blocksCertified('warn', true), true)
  assert.equal(blocksCertified('warn', false), false)
  assert.equal(blocksCertified('allow', true), false)
})

test('applySummary counts log outcomes', () => {
  const log = [{ outcome: 'applied' }, { outcome: 'applied' }, { outcome: 'skipped' }, { outcome: 'error' }]
  assert.deepEqual(applySummary(log), { applied: 2, skipped: 1, blocked: 0, error: 1 })
})
