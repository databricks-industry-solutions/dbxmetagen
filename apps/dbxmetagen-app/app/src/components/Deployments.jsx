import { apiFetch } from '../deployment'
import { useEffect, useState } from 'react'
import { PageHeader } from './ui'

// Registry of Deployments: a named pairing of source tables, an ontology bundle (or none),
// a domain taxonomy and an output schema that the Deployment owns. All validation runs on the
// server; this page shows its errors inline. Not an access boundary: anyone who can use the
// app can see every Deployment.
const EMPTY = { deployment_id: '', name: '', patterns: '', ontology_bundle: '', domain_config: '',
  output_catalog: '', output_schema: '', is_default: false }

export default function Deployments() {
  const [rows, setRows] = useState([])
  const [bundles, setBundles] = useState([])
  const [domains, setDomains] = useState([])
  const [form, setForm] = useState(null)
  const [errors, setErrors] = useState([])
  const [notice, setNotice] = useState('')
  const [preview, setPreview] = useState({})
  const [busy, setBusy] = useState(false)

  const load = () => apiFetch('/api/deployments').then(r => (r.ok ? r.json() : [])).then(setRows).catch(() => setRows([]))
  useEffect(() => {
    load()
    apiFetch('/api/ontology/bundles').then(r => (r.ok ? r.json() : [])).then(setBundles).catch(() => {})
    apiFetch('/api/domain-configs').then(r => (r.ok ? r.json() : [])).then(setDomains).catch(() => {})
  }, [])

  const edit = (d) => {
    setErrors([]); setNotice('')
    setForm(d ? { deployment_id: d.deployment_id, name: d.name, patterns: (d.table_patterns || []).join('\n'),
      ontology_bundle: d.ontology_bundle || '', domain_config: d.domain_config || '',
      output_catalog: d.output_catalog || '', output_schema: d.output_schema || '', is_default: !!d.is_default }
      : { ...EMPTY })
  }

  const save = async () => {
    setBusy(true); setErrors([]); setNotice('')
    const body = { ...form, table_patterns: form.patterns.split(/[\n,]/).map(s => s.trim()).filter(Boolean) }
    delete body.patterns
    try {
      const res = await apiFetch('/api/deployments', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) })
      const j = await res.json().catch(() => ({}))
      if (!res.ok) {
        const d = j.detail
        setErrors(Array.isArray(d?.errors) ? d.errors : [typeof d === 'string' ? d : `Save failed (${res.status})`])
        return
      }
      setNotice((j.warnings || []).join(' ') || 'Saved.')
      setForm(null); load()
    } finally { setBusy(false) }
  }

  const deactivate = async (d) => {
    if (!window.confirm(`Deactivate "${d.name}"? Its output schema and data are left untouched.`)) return
    await apiFetch(`/api/deployments/${encodeURIComponent(d.deployment_id)}`, { method: 'DELETE' })
    load()
  }

  const showPreview = async (d) => {
    const r = await apiFetch(`/api/deployments/${encodeURIComponent(d.deployment_id)}/preview`)
    const j = r.ok ? await r.json() : { error: 'Preview failed' }
    setPreview(p => ({ ...p, [d.deployment_id]: j }))
  }

  const set = (k) => (e) => setForm(f => ({ ...f, [k]: e.target.type === 'checkbox' ? e.target.checked : e.target.value }))

  return (
    <div className="space-y-4">
      <PageHeader title="Deployments"
        subtitle="Each Deployment owns one output schema and fixes its source tables, ontology and domain taxonomy"
        actions={<button className="btn-primary btn-md" onClick={() => edit(null)}>New Deployment</button>} />

      <p className="text-xs text-slate-500 dark:text-slate-400 max-w-3xl">
        To change a Deployment's ontology after it has run (including turning the ontology off), create a new
        Deployment with a fresh output schema. Output schemas must exist already; ask an admin to create one and
        grant access (<code>scripts/grant_app_permissions.sh --schema CATALOG.SCHEMA</code>). Results of a
        Deployment outside this app's home schema are reviewed in the workspace for now.
      </p>
      {notice && <p className="text-xs text-emerald-700 dark:text-emerald-300">{notice}</p>}

      {form && (
        <div className="card p-4 space-y-3 text-sm">
          <div className="grid grid-cols-1 md:grid-cols-2 gap-3">
            <label className="block">Name<input className="input-base mt-1" value={form.name} onChange={set('name')} /></label>
            <label className="block">Ontology
              <select className="select-base mt-1" value={form.ontology_bundle} onChange={set('ontology_bundle')}>
                <option value="">Default (general ontology)</option>
                <option value="none">None (no ontology)</option>
                {bundles.map(b => <option key={b.key} value={b.key}>{b.name || b.key}</option>)}
              </select>
            </label>
            <label className="block md:col-span-2">Source tables (one per line: catalog.schema.table or catalog.schema.*)
              <textarea className="input-base mt-1 font-mono text-xs" rows={3} value={form.patterns} onChange={set('patterns')} />
            </label>
            <label className="block">Domain taxonomy
              <select className="select-base mt-1" value={form.domain_config} onChange={set('domain_config')}>
                <option value="">From the ontology (or general)</option>
                {domains.map(d => <option key={d.key} value={d.key}>{d.name || d.key}</option>)}
              </select>
            </label>
            <div className="grid grid-cols-2 gap-2">
              <label className="block">Output catalog<input className="input-base mt-1" placeholder="required" value={form.output_catalog} onChange={set('output_catalog')} /></label>
              <label className="block">Output schema<input className="input-base mt-1" placeholder="required" value={form.output_schema} onChange={set('output_schema')} /></label>
            </div>
            <label className="flex items-center gap-2 text-xs"><input type="checkbox" checked={form.is_default} onChange={set('is_default')} />Default Deployment</label>
          </div>
          {errors.length > 0 && (
            <ul className="text-xs text-red-700 dark:text-red-300 list-disc pl-5 space-y-0.5">
              {errors.map((e, i) => <li key={i}>{e}</li>)}
            </ul>
          )}
          <div className="flex gap-2">
            <button className="btn-primary btn-md" disabled={busy} onClick={save}>{busy ? 'Saving…' : 'Save'}</button>
            <button className="btn-secondary btn-md" onClick={() => setForm(null)}>Cancel</button>
          </div>
        </div>
      )}

      <div className="card overflow-x-auto">
        <table className="w-full text-xs">
          <thead><tr className="text-left text-slate-500">
            <th className="p-2">Name</th><th className="p-2">Source tables</th><th className="p-2">Ontology</th>
            <th className="p-2">Output schema</th><th className="p-2">Rev</th><th className="p-2"></th>
          </tr></thead>
          <tbody>
            {rows.length === 0 && <tr><td className="p-3 text-slate-400" colSpan={6}>No Deployments yet. Launches without one keep today's free-form behavior.</td></tr>}
            {rows.map(d => (
              <tr key={d.deployment_id} className="border-t border-slate-100 dark:border-dbx-navy-400/30 align-top">
                <td className="p-2 font-medium">{d.name}{d.is_default && <span className="ml-1 text-[10px] text-dbx-lava">default</span>}</td>
                <td className="p-2 font-mono">{(d.table_patterns || []).join(', ')}
                  {preview[d.deployment_id] && <div className="text-slate-500 mt-1">{preview[d.deployment_id].error
                    || `${(preview[d.deployment_id].tables || []).length} tables right now`}</div>}
                </td>
                <td className="p-2">{d.ontology_bundle === 'none' || d.ontology_bundle === 'off' ? 'None' : (d.ontology_bundle || 'Default')}</td>
                <td className="p-2 font-mono">{d.output_fq}{d.is_home && <span className="ml-1 text-[10px] text-slate-400">home</span>}</td>
                <td className="p-2">{d.revision}</td>
                <td className="p-2 whitespace-nowrap space-x-2">
                  <button className="text-dbx-lava hover:underline" onClick={() => showPreview(d)}>Preview</button>
                  <button className="text-dbx-lava hover:underline" onClick={() => edit(d)}>Edit</button>
                  <button className="text-slate-500 hover:underline" onClick={() => deactivate(d)}>Deactivate</button>
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </div>
  )
}
