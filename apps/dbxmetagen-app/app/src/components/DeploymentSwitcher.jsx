import { apiFetch, getActiveDeployment, setActiveDeployment } from '../deployment'
import { useEffect, useState } from 'react'
import { invalidateCache } from '../apiCache'

// Header picker: which Deployment's output schema THIS TAB works on. Each tab keeps its own
// choice. It is a working context, not an access control.
export default function DeploymentSwitcher() {
  const [rows, setRows] = useState([])
  const active = getActiveDeployment()
  useEffect(() => {
    apiFetch('/api/deployments').then(r => (r.ok ? r.json() : [])).then(d => {
      const list = Array.isArray(d) ? d : []
      setRows(list)
      // A remembered Deployment that no longer exists: go back to the default.
      if (active && !list.some(x => x.deployment_id === active)) {
        setActiveDeployment('')
        invalidateCache()
        window.location.reload()
      }
    }).catch(() => setRows([]))
  }, [])
  if (!rows.length) return null
  const dflt = rows.find(d => d.is_default)
  const choose = (id) => {
    if (id === active) return
    setActiveDeployment(id)
    invalidateCache()
    // Pages stay mounted once visited; a reload resets every view to the new output schema.
    window.location.reload()
  }
  return (
    <select value={active} onChange={e => choose(e.target.value)}
      title="Which output schema this tab works on. Each tab keeps its own choice. Not an access control."
      aria-label="Active Deployment"
      className="h-8 max-w-[14rem] rounded-lg bg-white/10 border border-white/10 text-dbx-oat text-xs px-2 hover:bg-white/20">
      <option value="">{dflt ? `${dflt.name} (default)` : 'Home schema'}</option>
      {rows.filter(d => !d.is_default).map(d => (
        <option key={d.deployment_id} value={d.deployment_id}>{d.name}</option>
      ))}
    </select>
  )
}
