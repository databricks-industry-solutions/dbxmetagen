// Tests for readGeneratedQuestions (genieQuestions.js): JSON and SSE responses.
import { test } from 'node:test'
import assert from 'node:assert/strict'
import { readGeneratedQuestions } from './genieQuestions.js'

const jsonRes = (data) => ({ headers: { get: () => 'application/json' }, json: async () => data })

// Streams the given SSE text in chunks of `size` characters, so events can split across reads.
const sseRes = (text, size = 7) => {
  const bytes = new TextEncoder().encode(text)
  let pos = 0
  let cancelled = false
  return {
    headers: { get: () => 'text/event-stream; charset=utf-8' },
    body: { getReader: () => ({
      read: async () => {
        if (cancelled || pos >= bytes.length) return { done: true, value: undefined }
        const value = bytes.slice(pos, pos + size); pos += size
        return { done: false, value }
      },
      cancel: async () => { cancelled = true },
    }) },
  }
}
const evt = (o) => `data: ${JSON.stringify(o)}\n\n`

test('JSON response returns questions and warning', async () => {
  const r = await readGeneratedQuestions(jsonRes({ questions: ['a?', 'b?'], warning: 'w' }))
  assert.deepEqual(r, { questions: ['a?', 'b?'], warning: 'w' })
})

test('JSON response with no questions returns an empty list', async () => {
  assert.deepEqual(await readGeneratedQuestions(jsonRes({})), { questions: [], warning: null })
})

test('SSE response reports progress and returns the done questions', async () => {
  const progress = []
  const text = evt({ event: 'status', message: 'Clustering 25 tables into themes...' })
    + evt({ event: 'themes', themes: [{ name: 'Sales', table_count: 12 }, { name: 'Ops', table_count: 13 }] })
    + evt({ event: 'done', questions: ['Which region grew fastest?', 'What is the backlog trend?'] })
  const r = await readGeneratedQuestions(sseRes(text), m => progress.push(m))
  assert.deepEqual(r.questions, ['Which region grew fastest?', 'What is the backlog trend?'])
  assert.deepEqual(progress, ['Clustering 25 tables into themes...', 'Themes: Sales (12 tables), Ops (13 tables)'])
})

test('SSE done event without a trailing newline is still read', async () => {
  const r = await readGeneratedQuestions(sseRes(`data: ${JSON.stringify({ event: 'done', questions: ['q?'] })}`))
  assert.deepEqual(r.questions, ['q?'])
})

test('SSE error event throws its message', async () => {
  const text = evt({ event: 'status', message: 'x' }) + evt({ event: 'error', message: 'model endpoint unavailable' })
  await assert.rejects(readGeneratedQuestions(sseRes(text)), /model endpoint unavailable/)
})

test('SSE stream that ends without a result throws', async () => {
  await assert.rejects(readGeneratedQuestions(sseRes(evt({ event: 'status', message: 'x' }))), /stopped before returning/)
})

test('malformed SSE lines are skipped', async () => {
  const r = await readGeneratedQuestions(sseRes('data: {not json\n\n' + evt({ event: 'done', questions: ['ok?'] })))
  assert.deepEqual(r.questions, ['ok?'])
})
