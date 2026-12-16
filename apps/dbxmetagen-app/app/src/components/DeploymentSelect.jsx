import { apiFetch } from '../deployment'
import { useEffect, useState } from 'react'

// Launch-time Deployment picker. "No Deployment" keeps the free-form pickers. When one is
// chosen, the server resolves tables, ontology, domain and output schema from the registry, so
// the parent should treat its own pickers as read-only.
export default function DeploymentSelect({ value, onChange }) {
  const [rows, setRows] = useState([])
  useEffect(() => {
    apiFetch('/api/deployments').then(r => (r.ok ? r.json() : [])).then(setRows).catch(() => setRows([]))
  }, [])
  if (!rows.length) return null
  const sel = rows.find(d => d.deployment_id === value)
  return (
    <div className="space-y-1">
      <label className="text-xs text-slate-500 dark:text-slate-400 block">Deployment</label>
      <select className="select-base !text-xs" value={value || ''} onChange={e => onChange(e.target.value || '', rows.find(d => d.deployment_id === e.target.value) || null)}>
        <option value="">No Deployment (choose tables and ontology below)</option>
        {rows.map(d => <option key={d.deployment_id} value={d.deployment_id}>{d.name}{d.is_default ? ' (default)' : ''}</option>)}
      </select>
      {sel && (
        <p className="text-xs text-slate-500 dark:text-slate-400">
          Tables <span className="font-mono">{(sel.table_patterns || []).join(', ')}</span>; ontology{' '}
          {sel.ontology_bundle === 'none' || sel.ontology_bundle === 'off' ? 'none' : (sel.ontology_bundle || 'default')}; results in{' '}
          <span className="font-mono">{sel.output_fq}</span>.
          {!sel.is_home && ' Outside the home schema: review results in the workspace (this app shows home data only).'}
        </p>
      )}
    </div>
  )
}
