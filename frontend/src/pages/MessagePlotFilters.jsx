import { intervals } from '../utils/messageMetrics'
import { codeName } from '../utils/codeName'
import styles from './MessageFieldPage.module.css'

export const FILTER_DEFAULTS = {
  trafficFilter: 'all', iidFilter: 'all', icao: '', observedOnly: false,
  ...Object.fromEntries(intervals.flatMap(({ from, to, lower, upper }) => [[from, lower], [to, upper]])),
}

export const TRAFFIC_OPTIONS = [
  { value: 'all', label: 'All traffic' },
  { value: 'df11', label: 'DF11' },
  { value: 'adsb', label: 'DF17 ADS-B' },
  { value: 'tisb', label: 'DF18 ADS-R/TIS-B' },
  { value: 'commb', label: 'DF20/21 Comm-B' },
  { value: 'surveillance', label: 'DF4/5 Surveillance' },
  { value: 'acas', label: 'DF0/16 ACAS' },
  { value: 'other', label: 'Other DF' },
]

function intervalError({ from, to, min, max, circular }, settings) {
  const a = settings[from]
  const b = settings[to]
  for (const value of [a, b]) {
    if (value == null) continue
    if (!Number.isFinite(value)) return 'Enter a number'
    if (value < min) return `Enter at least ${min}`
    if (value > max) return `Enter at most ${max}`
  }
  if (circular) {
    if (a === b || a === 360 || b === 0) return 'Use different angles, starting below 360° and ending above 0°'
  } else if (a != null && b !== FILTER_DEFAULTS[to] && a > b) {
    return 'Minimum exceeds maximum'
  }
  return null
}

export function validFilters(settings) {
  return intervals.every(interval => !intervalError(interval, settings))
}

function filterChips(settings) {
  const chips = []
  const { trafficFilter, iidFilter, icao, observedOnly } = settings
  if (trafficFilter !== 'all') {
    chips.push([TRAFFIC_OPTIONS.find(o => o.value === trafficFilter)?.label, { trafficFilter: 'all' }])
  }
  if (iidFilter !== 'all') chips.push([iidFilter === 'exclude-zero' ? 'Hide II-0' : codeName(iidFilter), { iidFilter: 'all' }])
  if (icao) chips.push([`ICAO ${icao}`, { icao: '' }])
  if (observedOnly) chips.push(['DF11 only', { observedOnly: false }])
  for (const { label, unit, from, to, circular } of intervals) {
    const a = settings[from]
    const b = settings[to]
    const reset = { [from]: FILTER_DEFAULTS[from], [to]: FILTER_DEFAULTS[to] }
    if (a === reset[from] && b === reset[to]) continue
    const bounds = circular ? `${a}° → ${b}°` :
      a == null ? `≤ ${b} ${unit}` : b === reset[to] ? `≥ ${a} ${unit}` : `${a} to ${b} ${unit}`
    chips.push([`${label} ${bounds}`, reset])
  }
  return chips
}

export default function MessagePlotFilters({ settings, update, open }) {
  const chips = filterChips(settings)
  return <>
    {open && <div className={styles.limits}>
      <label className={styles.controlGroup}>ICAO
        <input value={settings.icao} maxLength={6} placeholder="All"
          onChange={e => update({ icao: e.target.value.toUpperCase().replace(/[^0-9A-F]/g, '') })} />
      </label>
      {intervals.map(interval => {
        const { label, unit, from, to, min, max, circular } = interval
        const error = intervalError(interval, settings)
        return <div key={from} className={styles.controlGroup}>
          <span>{label} ({unit})</span>
          <div>
            {[from, to].map(key => <input key={key} type="number" step="any" min={min} max={max}
              aria-label={`${label} ${key === from ? 'from' : 'to'} (${unit})`} aria-invalid={!!error}
              placeholder={circular ? String(FILTER_DEFAULTS[key]) : key === from ? 'Min' : 'Max'}
              value={settings[key] === FILTER_DEFAULTS[key] ? '' : settings[key]}
              onChange={e => update({ [key]: e.target.value === '' ? FILTER_DEFAULTS[key] : e.target.valueAsNumber })} />)}
          </div>
          {error && <small role="alert">{error}</small>}
        </div>
      })}
      <label style={{ alignSelf: 'center' }}>
        <input type="checkbox" checked={settings.observedOnly}
          onChange={e => update({ observedOnly: e.target.checked })} /> DF11 only
      </label>
    </div>}
    {!!chips.length && <div className={styles.meta}>
      {chips.map(([label, reset]) => <button key={Object.keys(reset)[0]} aria-label={`Remove ${label}`}
        onClick={() => update(reset)}>{label} ×</button>)}
      <button onClick={() => update(FILTER_DEFAULTS)}>Clear all filters</button>
    </div>}
  </>
}
