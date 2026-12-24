import { emptyFilters, filterProblem } from '../utils/coverageFilters'
import { TYPE_GROUPS } from '../utils/typeGroups'
import styles from '../pages/CoveragePage.module.css'

const bands = [[0,1000],[1000,3000],[3000,6000],[6000,10000],[10000,20000],[20000,45000]]
const names = { icao: 'ICAO hex', type: 'Type code', operator: 'Operator' }
// Each limit: its two fields, their unit and what the fields are called.
const limits = [
  { name: 'Altitude', unit: 'ft', keys: ['min_alt', 'max_alt'], ends: ['Min', 'Max'], step: 1 },
  { name: 'Range', unit: 'nm', keys: ['min_range', 'max_range'], ends: ['Min', 'Max'], step: 'any' },
  { name: 'Bearing', unit: '°', keys: ['bearing_from', 'bearing_to'], ends: ['From', 'To'], step: 'any', max: 360 },
]

export default function CoverageFilters({ filters, setFilters, options, open }) {
  const patch = changes => setFilters(old => ({ ...old, ...changes }))
  const active = Object.keys(filters).filter(key => filters[key] !== emptyFilters[key])
  const label = key => {
    if (key === 'military') return 'Military'
    if (key === 'source') return filters.source === 'direct' ? 'ADS-B' : 'MLAT'
    if (key === 'group') return TYPE_GROUPS.find(g => g.value === filters.group)?.label
    const limit = limits.find(l => l.keys.includes(key))
    if (!limit) return names[key] + ' ' + filters[key]
    const { name, unit, keys } = limit
    return `${name} ${key === keys[0] ? 'from' : 'to'} ${(+filters[key]).toLocaleString()}${unit === '°' ? '' : ' '}${unit}`
  }
  const problem = filterProblem(filters)
  return <>
    {open && <div className={styles.drawer}>
      <select aria-label="Position source" value={filters.source} onChange={e => patch({source:e.target.value})}>
        <option value="">ADS-B and MLAT</option><option value="direct">ADS-B</option><option value="mlat">MLAT</option>
      </select>
      <label><input type="checkbox" checked={filters.military} onChange={e => patch({military:e.target.checked})}/> Military</label>
      <select aria-label="Aircraft type" value={filters.group} onChange={e => patch({group:e.target.value,type:''})}>
        <option value="">All aircraft types</option>
        {TYPE_GROUPS.map(g => <option key={g.value} value={g.value}>{g.label}</option>)}
      </select>
      {['icao','type','operator'].map(key => <input key={key} aria-label={names[key]} placeholder={names[key]}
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
        <option value="-1">{filters.min_alt || filters.max_alt ? 'Other altitudes' : 'Any altitude'}</option>
        {bands.map(([a,b],i) => <option value={i} key={a}>{a.toLocaleString()}–{b.toLocaleString()} ft</option>)}
      </select>
      {limits.map(({ name, unit, keys, ends, step, max }) => {
        const wrong = problem && filterProblem({ ...emptyFilters, [keys[0]]: filters[keys[0]], [keys[1]]: filters[keys[1]] })
        return <span key={name} className={styles.pair} role="group" aria-label={`${name} (${unit})`}>{name} ({unit})
          {keys.map((key, i) => <input key={key} type="number" min="0" max={max} step={step}
            aria-label={`${name} ${ends[i].toLowerCase()} (${unit})`} placeholder={ends[i]} aria-invalid={Boolean(wrong)}
            value={filters[key]} onChange={e => patch({[key]:e.target.value})}/>)}
          {wrong && <span className={styles.problem} role="alert">{wrong}</span>}
        </span>
      })}
    </div>}
    {active.length > 0 && <div className={styles.chips}>
      {active.map(key => <button key={key} aria-label={'Remove filter: ' + label(key)}
        onClick={() => patch({[key]:emptyFilters[key]})}>{label(key)} ×</button>)}
      <button onClick={() => setFilters(emptyFilters)}>Clear all</button>
    </div>}
  </>
}
