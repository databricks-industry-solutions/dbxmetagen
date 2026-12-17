// Reads a /api/genie/generate-questions response. For up to 20 tables the server returns plain
// JSON; above that it streams SSE events: status, themes, done, error.
// Returns { questions, warning }. Throws on an error event or a stream with no result.
export async function readGeneratedQuestions(res, onProgress = () => {}) {
  const type = res.headers?.get?.('content-type') || ''
  if (!type.includes('text/event-stream')) {
    const data = await res.json()
    return { questions: data.questions || [], warning: data.warning || null }
  }

  const reader = res.body.getReader()
  const decoder = new TextDecoder()
  let buffer = ''
  while (true) {
    const { done, value } = await reader.read()
    if (value) buffer += decoder.decode(value, { stream: !done })
    const lines = buffer.split('\n')
    buffer = done ? '' : (lines.pop() || '')
    for (const line of lines) {
      if (!line.startsWith('data: ')) continue
      let evt
      try { evt = JSON.parse(line.slice(6)) } catch { continue }
      if (evt.event === 'status') onProgress(evt.message)
      else if (evt.event === 'themes') {
        onProgress(`Themes: ${(evt.themes || []).map(t => `${t.name} (${t.table_count} tables)`).join(', ')}`)
      } else if (evt.event === 'done') {
        reader.cancel().catch(() => {})
        return { questions: evt.questions || [], warning: evt.warning || null }
      } else if (evt.event === 'error') {
        reader.cancel().catch(() => {})
        throw new Error(evt.message || 'Question generation failed')
      }
    }
    if (done) break
  }
  throw new Error('Question generation stopped before returning any questions. Try again, or select fewer tables.')
}
