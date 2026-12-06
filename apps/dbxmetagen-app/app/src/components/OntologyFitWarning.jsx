import { apiFetch } from '../deployment'
import { useEffect, useState } from 'react'

// Warn-only ontology fit badge. A low fit score is evidence the ontology doesn't fit the
// estate; a high score proves nothing, so this renders a warning or nothing -- never a
// "good fit" message. `bundle` limits it to one bundle key (empty = all bundles).
export default function OntologyFitWarning({ bundle = '' }) {
  const [warnings, setWarnings] = useState([])
  const [mixed, setMixed] = useState([])
  useEffect(() => {
    let alive = true
    apiFetch('/api/ontology/fit')
      .then(r => (r.ok ? r.json() : { bundles: [] }))
      .then(d => {
        if (!alive) return
        const rows = (d.bundles || []).filter(b => b.warning && (!bundle || b.bundle === bundle))
        setWarnings(rows)
        setMixed(d.mixed_bundles ? (d.bundles || []).map(b => b.bundle) : [])
      })
      .catch(() => alive && setWarnings([]))
    return () => { alive = false }
  }, [bundle])
  if (!warnings.length && !mixed.length) return null
  return (
    <div className="mt-2 space-y-1">
      {mixed.length > 0 && (
        <p className="text-xs rounded px-2 py-1 bg-amber-50 text-amber-800 dark:bg-amber-900/20 dark:text-amber-300 border border-amber-200/60 dark:border-amber-700/30">
          This output schema holds more than one ontology ({mixed.join(', ')}). That layout is legacy: use one output
          schema per ontology (create a Deployment for each).
        </p>
      )}
      {warnings.map(w => (
        <p key={w.bundle} className="text-xs rounded px-2 py-1 bg-amber-50 text-amber-800 dark:bg-amber-900/20 dark:text-amber-300 border border-amber-200/60 dark:border-amber-700/30">
          <span className="font-semibold">{w.bundle}:</span> {w.warning}
        </p>
      ))}
    </div>
  )
}
