import { emptyFilters } from '../utils/coverageFilters'
import { TYPE_GROUPS } from '../utils/typeGroups'
import styles from '../pages/CoveragePage.module.css'

const bands = [[0,1000],[1000,3000],[3000,6000],[6000,10000],[10000,20000],[20000,45000]]
const bounds = { min_alt: 'Min ft', max_alt: 'Max ft', min_range: 'Min nm', max_range: 'Max nm', bearing_from: 'From °', bearing_to: 'To °' }

export default function CoverageFilters({ filters, setFilters, options, open }) {
  const patch = changes => setFilters(old => ({ ...old, ...changes }))
  const active = Object.keys(filters).filter(key => filters[key] !== emptyFilters[key])
  const label = key => {
    if (key === 'military') return 'Military'
    if (key === 'source') return filters.source === 'direct' ? 'Direct ADS-B' : 'MLAT'
    if (key === 'group') return TYPE_GROUPS.find(g => g.value === filters.group)?.label
    return (bounds[key] || key.toUpperCase()) + ' ' + filters[key]
  }
  return <>
    {open && <div className={styles.drawer}>
      <select aria-label="Position source" value={filters.source} onChange={e => patch({source:e.target.value})}>
        <option value="">All sources</option><option value="direct">Direct ADS-B</option><option value="mlat">MLAT</option>
      </select>
      <label><input type="checkbox" checked={filters.military} onChange={e => patch({military:e.target.checked})}/> Military</label>
      <select aria-label="Type group" value={filters.group} onChange={e => patch({group:e.target.value,type:''})}>
        <option value="">All groups</option>
        {TYPE_GROUPS.map(g => <option key={g.value} value={g.value}>{g.label}</option>)}
      </select>
      {['icao','type','operator'].map(key => <input key={key} aria-label={key} placeholder={key.toUpperCase()}
        maxLength={key === 'icao' ? 6 : undefined} list={'cov-' + key} value={filters[key]}
        onChange={e => patch({[key]:key === 'operator' ? e.target.value : e.target.value.toUpperCase().trim(),
          ...(key === 'type' ? {group:''} : {})})}/>)}
      {['operator','type'].map(key => <datalist key={key} id={'cov-' + key}>
        {options[key]?.map(v => <option key={v} value={v}/>)}
      </datalist>)}
      <select aria-label="Altitude band" value={bands.findIndex(([a,b]) => String(a) === filters.min_alt && String(b) === filters.max_alt)}
        onChange={e => {
          const [a,b] = bands[e.target.value] ?? ['','']
          patch({min_alt:String(a),max_alt:String(b)})
        }}>
        <option value="-1">Custom / all ft</option>
        {bands.map(([a,b],i) => <option value={i} key={a}>{a}–{b} ft</option>)}
      </select>
      {Object.entries(bounds).map(([key,name]) => <label key={key}>{name} <input type="number" min="0"
        max={key.startsWith('bearing') ? 360 : undefined} step={key.endsWith('alt') ? 1 : 'any'}
        aria-label={name} value={filters[key]} onChange={e => patch({[key]:e.target.value})}/></label>)}
    </div>}
    {active.length > 0 && <div className={styles.chips}>
      {active.map(key => <button key={key} className={styles.btnActive} onClick={() => patch({[key]:emptyFilters[key]})}>{label(key)} ×</button>)}
      <button className={styles.btn} onClick={() => setFilters(emptyFilters)}>Clear all</button>
    </div>}
  </>
}
