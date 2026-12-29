import { useState, useEffect, useRef } from 'react'
import { usePreference } from '../hooks/usePreference'
import { useMessageRates } from '../hooks/useMessageRates'
import { useRowsInView } from '../hooks/useRowsInView'
import { useRowKeys } from '../hooks/useRowKeys'
import { direction, rangeBearing, verticalSpeed } from '../utils/liveTraffic'
import styles from './AircraftTable.module.css'
import { formatOperator } from '../utils/formatOperator'
import { formatSignalDbfs, signalColour, signalStrengthPercent } from '../utils/signal'
import { useTableSettings, clearFilters } from '../hooks/useTableSettings'
import { emergencyLabel } from '../utils/category'
import { describeCategory, wakeName } from '../utils/typeCategory'
import { acasThreats, filters, retainOrder, selectTraffic, toggleFilter } from '../utils/liveFilters'
import { measurementAge, positionLabel } from '../utils/liveStatus'
import { useUrlState } from '../hooks/useUrlState'

const WTC_CLASS = { L: styles.wtcL, M: styles.wtcM, H: styles.wtcH, J: styles.wtcJ }

function WtcBadge({ wtc }) {
  if (!wtc) return null
  return <span title={'Wake category: ' + wakeName(wtc)} className={`${styles.wtcBadge} ${WTC_CLASS[wtc] ?? ''}`}>{wtc}</span>
}

function fmtTypeTooltip(ac) {
  const parts = []
  if (ac.type_full_name) parts.push(ac.type_full_name)
  if (ac.type_category)  parts.push(describeCategory(ac.type_category))
  if (ac.type_desc && ac.type_desc !== ac.type_full_name) parts.push(ac.type_desc)
  return parts.join(' · ') || undefined
}

function fmtAlt(alt) {
  if (alt == null) return '—'
  return alt.toLocaleString() + ' ft'
}

function fmtAge(age) {
  return { label: `${age} s`, fresh: age < 5, stale: age >= 30 }
}

function SignalBar({ value }) {
  const pct = signalStrengthPercent(value) ?? 0
  const colour = signalColour(value)
  return (
    <div className={styles.signalWrap} title={formatSignalDbfs(value)}>
      <div className={styles.signalBar} style={{ width: `${pct}%`, background: colour }} />
    </div>
  )
}

const COLUMNS = [
  { key: 'icao',         label: 'ICAO' },
  { key: 'registration', label: 'Registration' },
  { key: 'callsign',     label: 'Callsign' },
  { key: 'type_code',    label: 'Type' },
  { key: 'operator',     label: 'Operator' },
  { key: 'year',         label: 'Year' },
  { key: 'country',      label: 'Country' },
  { key: 'altitude',     label: 'Altitude' },
  { key: 'range_nm',     label: 'Range · bearing', title: 'Distance and bearing from the receiver' },
  { key: 'gs', label: 'GS', title: 'Ground speed' },
  { key: 'vertical_rate_fpm', label: 'V/S', title: 'Vertical speed' },
  { key: 'track', label: 'Track', title: 'Direction over the ground' },
  { key: 'airspeed_kts', label: 'Airspeed', title: 'Indicated or true airspeed' },
  { key: 'heading_deg',  label: 'Hdg', title: 'Heading' },
  { key: 'squawk',       label: 'Squawk' },
  { key: 'signal',       label: 'Signal' },
  { key: 'recentRate', label: 'Msg/s', title: 'Messages per second, last 5 s' },
  { key: 'msg_count',    label: 'Messages' },
  { key: 'age',          label: 'Last seen' },
]

function sortAircraft(aircraft, col, asc, order) {
  const ranks = order && new Map(order.map((id, i) => [id, i]))
  return [...aircraft].sort((a, b) => {
    // Emergencies always pinned to top
    const ae = emergencyLabel(a)
    const be = emergencyLabel(b)
    if (ae && !be) return -1
    if (!ae && be) return 1

    if (ranks) return ranks.get(a.icao) - ranks.get(b.icao)

    let av = a[col], bv = b[col]
    // nulls last regardless of direction
    if (av == null && bv == null) return 0
    if (av == null) return 1
    if (bv == null) return -1
    // signal: less-negative dBFS is stronger, so invert for intuitive "best first"
    if (col === 'signal') { av = -av; bv = -bv }
    const cmp = typeof av === 'string' ? av.localeCompare(bv) : av - bv
    return asc ? cmp : -cmp
  })
}

const quickFilters = ['military', 'mlat', 'interesting', 'emergency', 'acas']

function Measurement({ value, age, elapsed, name }) {
  const seconds = measurementAge(age, elapsed)
  const old = seconds == null || seconds >= 30
  const description = seconds == null ? 'age unknown' : `updated ${seconds} s ago`
  return (
    <td className={old ? styles.old : undefined} title={value === '—' ? undefined : name + ' ' + description}>
      {value}
      {value !== '—' && old && <small> · {seconds == null ? 'age unknown' : seconds + ' s ago'}</small>}
    </td>
  )
}

export default function AircraftTable({ aircraft, watchlist, elapsed = 0, selectedIcao, onSelectIcao }) {
  const [full, setFull] = usePreference('live.fullTable', false)
  const toggleFull = () => setFull(!full)
  const [settings, update] = useTableSettings(COLUMNS)
  const { sortCol, sortAsc, hidden, active, range, altitude } = settings
  const [query, setQuery] = useUrlState('q', '')
  const [panel, setPanel] = useState('')
  const [order, setOrder] = useState(null)
  const search = useRef(null)
  const frozen = order !== null
  const visible = key => !full || !hidden.includes(key)

  useEffect(() => {
    function focusSearch(event) {
      if (event.key !== '/' || event.ctrlKey || event.metaKey || event.altKey ||
          event.target.isContentEditable || event.target.matches('input, textarea, select')) return
      event.preventDefault()
      search.current.focus()
      search.current.select()
    }
    window.addEventListener('keydown', focusSearch)
    return () => window.removeEventListener('keydown', focusSearch)
  }, [])

  useEffect(() => {
    if (frozen) setOrder(previous => retainOrder(previous, aircraft))
  }, [aircraft, frozen])

  function handleSort(key) {
    setOrder(null)
    update({ sortCol: key, sortAsc: key === sortCol ? !sortAsc : true })
  }

  const rates = useMessageRates(aircraft)
  const threatSet = acasThreats(aircraft)

  const { matches: filtered, counts } = selectTraffic(aircraft, query, settings, {
    watched: new Set(watchlist), threats: threatSet, elapsed,
  })
  const sortable = sortCol === 'recentRate'
    ? filtered.map(ac => ({ ...ac, recentRate: rates.get(ac.icao) }))
    : filtered
  const sorted = sortAircraft(sortable, sortCol, sortAsc, frozen ? retainOrder(order, aircraft) : null)
  const { wrapRef, bodyRef, drawn, rest } = useRowsInView(sorted.length, full)
  const { keys, rowButton } = useRowKeys(sorted.slice(0, drawn).map(ac => ac.icao))
  const columnCount = COLUMNS.filter(c => visible(c.key)).length
  const limited = active.length || range !== '' || altitude !== '' || query
  const clearAll = () => { update(clearFilters); setQuery('') }
  const unavailable = key => (key === 'watched' && !watchlist) ||
    (key === 'new' && aircraft.length > 0 && aircraft.every(ac => ac.tracked_s == null))
  const filterButton = key => (
    <button key={key} type="button" disabled={unavailable(key) && !active.includes(key)} aria-pressed={active.includes(key)}
      onClick={() => update({ active: toggleFilter(active, key) })}>
      {filters[key][0]} <span>{unavailable(key) ? '—' : counts[key]}</span>
    </button>
  )

  return (
    <div className={styles.container}>
      <div className={styles.heading}>
        Live aircraft
        <span className={styles.count}>{filtered.length} / {aircraft.length}</span>
        <input ref={search} className={styles.search} type="search" aria-label="Search aircraft"
          placeholder="Search aircraft" title="Press / to search" aria-keyshortcuts="/" value={query} onChange={e => setQuery(e.target.value)}
          onKeyDown={e => { if (e.key === 'Escape') setQuery('') }} />
        {!query && <kbd className={styles.key} aria-hidden="true">/</kbd>}
        <select aria-label="Sort aircraft by" value={sortCol} onChange={e => handleSort(e.target.value)}>
          {COLUMNS.map(c => <option key={c.key} value={c.key}>{c.label}</option>)}
        </select>
        <button aria-label="Reverse sort" onClick={() => handleSort(sortCol)}>{sortAsc ? '↑' : '↓'}</button>
        <button aria-pressed={frozen} title="Keep row order while values update. Emergencies stay first."
          onClick={() => setOrder(frozen ? null : sorted.map(ac => ac.icao))}>
          {frozen ? 'Resume sort' : 'Freeze order'}
        </button>
        {full && <button aria-expanded={panel === 'columns'} onClick={() => setPanel(panel === 'columns' ? '' : 'columns')}>Columns</button>}
        <button onClick={() => { toggleFull(); setPanel('') }}>
          {full ? 'Compact view' : 'Full table'}
        </button>
        <div className={styles.filterGroup}>
          <button aria-pressed={!limited} onClick={clearAll}>All <span>{aircraft.length}</span></button>
          {quickFilters.map(filterButton)}
          {active.filter(key => !quickFilters.includes(key)).map(filterButton)}
          <button aria-expanded={panel === 'filters'} onClick={() => setPanel(panel === 'filters' ? '' : 'filters')}>More filters</button>
          {range !== '' && <button onClick={() => update({ range: '' })}>≤ {range} nm ×</button>}
          {altitude !== '' && <button onClick={() => update({ altitude: '' })}>≤ {altitude} ft ×</button>}
          {limited && <button data-kind="text" onClick={clearAll}>Clear filters</button>}
        </div>
        {panel === 'filters' && (
          <div className={styles.options}>
            {Object.keys(filters).filter(key => !quickFilters.includes(key) && !active.includes(key)).map(filterButton)}
            <label>Within (nm) <input type="number" min="0" value={range} onChange={e => update({ range: e.target.value })} /></label>
            <label>Below (ft) <input type="number" value={altitude} onChange={e => update({ altitude: e.target.value })} /></label>
          </div>
        )}
        {panel === 'columns' && (
          <div className={styles.options}>
            {COLUMNS.filter(c => c.key !== 'icao').map(c => (
              <label key={c.key}><input type="checkbox" checked={!hidden.includes(c.key)}
                onChange={() => update({ hidden: hidden.includes(c.key) ? hidden.filter(k => k !== c.key) : [...hidden, c.key] })} /> {c.label}</label>
            ))}
            <button onClick={() => update({ hidden: [] })}>Show all</button>
          </div>
        )}
      </div>
      <div ref={wrapRef} className={styles.scrollWrap}>
        <table aria-rowcount={sorted.length + 1} className={full ? styles.table : styles.table + " " + styles.compact}>
          <thead>
            <tr>
              {COLUMNS.filter(c => visible(c.key)).map(({ key, label, title }) => (
                <th
                  key={key}
                  title={title}
                  aria-sort={!frozen && sortCol === key ? (sortAsc ? 'ascending' : 'descending') : undefined}
                >
                  <button type="button" className={styles.sortable} onClick={() => handleSort(key)}>
                    {label}
                    <span aria-hidden="true">
                      {!frozen && sortCol === key ? (sortAsc ? ' ▲' : ' ▼') : ' ⇅'}
                    </span>
                  </button>
                </th>
              ))}
            </tr>
          </thead>
          <tbody ref={bodyRef} {...keys}>
            {sorted.slice(0, drawn).map(ac => {
              const { label, fresh, stale } = ac.age == null ? { label: '—' } : fmtAge(measurementAge(ac.age, elapsed))
              const source = positionLabel(ac)
              const emergency = emergencyLabel(ac)
              const rowClass = emergency ? styles.emergencyRow
                : ac.acas_ra_active          ? styles.acasRow
                : ac.military                ? styles.militaryRow
                : ac.interesting             ? styles.interestingRow
                : undefined
              return (
                <tr
                  key={ac.icao}
                  className={`${rowClass ?? ''} ${styles.clickable}`}
                  aria-current={ac.icao === selectedIcao ? 'true' : undefined}
                  onClick={() => onSelectIcao?.(ac.icao)}
                >
                  <td className={styles.icao}>
                    {/* Its click reaches the row, which opens the aircraft. */}
                    <button type="button" data-kind="text" className={styles.open} {...rowButton(ac.icao)}>{ac.icao}</button>
                    {emergency && <span className={styles.emergencyBadge} title={emergency}>EMERGENCY</span>}
                    {ac.military       && <span className={styles.milBadge} title="Military">MIL</span>}
                    {ac.interesting    && <span className={styles.intBadge} title="Interesting">INT</span>}
                    {ac.sighting_count === 1 && <span className={styles.newBadge} title="First visit">FIRST</span>}
                    <span className={source === 'MLAT' ? styles.mlatBadge : styles.source}
                      title={source === 'MLAT' ? [ac.mlat_source, `${(ac.mlat_msg_count ?? 0).toLocaleString()} messages`].filter(Boolean).join(' · ')
                        : source === 'EST' ? 'Estimated position' : undefined}>
                      {source}
                    </span>
                    {ac.acas_ra_active && (
                      <span className={styles.acasBadge} title={ac.acas_ra_desc ?? 'ACAS advisory'}>ACAS</span>
                    )}
                    {!ac.acas_ra_active && threatSet.has(ac.icao) && (
                      <span className={styles.thrBadge} title="Other aircraft in this ACAS advisory">ACAS</span>
                    )}
                  </td>
                  {visible('registration') && <td className={styles.registration}>{ac.registration ?? '—'}</td>}
                  {visible('callsign') && <td className={styles.callsign}>{ac.callsign ?? '—'}</td>}
                  {visible('type_code') && <td title={fmtTypeTooltip(ac)}>
                    <div className={styles.typeCell}>
                      <span>{ac.type_code ?? '—'}</span>
                      <WtcBadge wtc={ac.wtc} />
                    </div>
                  </td>}
                  {visible('operator') && <td className={styles.operator} title={formatOperator(ac.operator) ?? undefined}>{formatOperator(ac.operator) ?? '—'}</td>}
                  {visible('year') && <td>{ac.year ?? '—'}</td>}
                  {visible('country') && <td>{ac.country ?? '—'}</td>}
                  {visible('altitude') && <Measurement name="Altitude" value={fmtAlt(ac.altitude)} age={ac.last_alt_age} elapsed={elapsed} />}
                  {visible('range_nm') && <Measurement name="Position" value={rangeBearing(ac.range_nm, ac.bearing_deg)} age={ac.last_pos_age} elapsed={elapsed} />}
                  {visible('gs') && <td>{ac.gs != null ? `${Math.round(ac.gs)} kt` : '—'}</td>}
                  {visible('vertical_rate_fpm') && <td>{verticalSpeed(ac.vertical_rate_fpm)}</td>}
                  {visible('track') && <td>{direction(ac.track)}</td>}
                  {visible('airspeed_kts') && <td>{ac.airspeed_kts != null ? `${ac.airspeed_kts} kt ${ac.airspeed_type ?? ''}`.trim() : '—'}</td>}
                  {visible('heading_deg') && <td>{ac.heading_deg != null ? `${ac.heading_deg}°` : '—'}</td>}
                  {visible('squawk') && <td>
                    {ac.squawk ?? '—'}
                  </td>}
                  {visible('signal') && <td><SignalBar value={ac.signal} /></td>}
                  {visible('recentRate') && <td>{rates.get(ac.icao)?.toFixed(1) ?? '—'}</td>}
                  {visible('msg_count') && <td className={styles.msgCount}>{ac.msg_count?.toLocaleString() ?? '—'}</td>}
                  {visible('age') && <td className={fresh ? styles.fresh : stale ? styles.stale : undefined}>
                    {label}
                  </td>}
                </tr>
              )
            })}
            {rest > 0 && <tr aria-hidden="true" className={styles.rest}><td colSpan={columnCount} style={{ height: rest }} /></tr>}
            {aircraft.length === 0 && (
              <tr>
                <td colSpan={columnCount} className={styles.empty}>No aircraft in range</td>
              </tr>
            )}
            {aircraft.length > 0 && filtered.length === 0 && (
              <tr>
                <td colSpan={columnCount} className={styles.empty}>
                  No aircraft match these filters. <button data-kind="text" onClick={clearAll}>Clear filters</button>
                </td>
              </tr>
            )}
          </tbody>
        </table>
      </div>
    </div>
  )
}
