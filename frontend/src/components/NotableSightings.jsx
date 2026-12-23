import { useEffect, useRef, useState } from 'react'
import { formatOperator } from '../utils/formatOperator'
import { useReloadableFetch } from '../utils/useFetch'
import {
  DEFAULT_SIGHTINGS, FLEET_FILTERS, sightingBadges, sightingsCsv, sightingsQuery,
} from '../utils/sightings'
import s from './NotableSightings.module.css'

const API_BASE = '/api/history/notable'
const PAGE_SIZE = 50
const STORAGE_KEY = 'sightings.filters.v1'

const FLAGS = {
  all: 'All notable', all_aircraft: 'All aircraft', watchlist: 'Watchlist',
  new: 'First ever', returning: 'Returning', visited: 'Recorded visits',
  interesting: 'Interesting', rare: 'Rare', unique_sighting: 'Seen once',
  military: 'Military', foreign_military: 'Foreign military', home_military: 'Home military',
  unknown_military: 'Military, country unknown', registered: 'Registered', unregistered: 'Unregistered',
}
// These need the home country.
const ORIGIN_FLAGS = new Set(['foreign_military', 'home_military', 'unknown_military'])
const TIMEFRAMES = [[1, '24h'], [7, '7d'], [30, '30d'], [90, '90d'], [null, 'All time']]
const COLUMNS = {
  icao: 'ICAO', registration: 'Reg', type_code: 'Type', operator: 'Operator / owner',
  year: 'Year', country: 'Country', flags: 'Flags', first_seen: 'First seen',
  last_seen: 'Last seen', sighting_count: 'Sessions', absence_seconds: 'Gap',
}

function initialFilters(exploreFilters) {
  if (exploreFilters) return { ...DEFAULT_SIGHTINGS, flag: 'all_aircraft', days: null, ...exploreFilters }
  try {
    return { ...DEFAULT_SIGHTINGS, ...JSON.parse(sessionStorage.getItem(STORAGE_KEY)) }
  } catch {
    return DEFAULT_SIGHTINGS
  }
}

function fmtTime(ts) {
  if (ts == null) return '—'
  const date = new Date(ts * 1000)
  return date.toLocaleString(undefined, {
    year: date.getFullYear() === new Date().getFullYear() ? undefined : 'numeric',
    month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit', hour12: false,
  })
}

function fmtGap(seconds) {
  if (seconds == null) return '—'
  if (seconds >= 86400) return Math.floor(seconds / 86400) + 'd'
  if (seconds >= 3600) return Math.floor(seconds / 3600) + 'h'
  if (seconds >= 60) return Math.floor(seconds / 60) + 'm'
  return seconds + 's'
}

function Pager({ page, total, onPage }) {
  if (total <= PAGE_SIZE) return null
  const last = Math.ceil(total / PAGE_SIZE) - 1
  return (
    <div className={s.pagination}>
      <button aria-label="First page" disabled={!page} onClick={() => onPage(0)}>«</button>
      <button aria-label="Previous page" disabled={!page} onClick={() => onPage(page - 1)}>‹</button>
      <span>{(page * PAGE_SIZE + 1).toLocaleString()}–{Math.min((page + 1) * PAGE_SIZE, total).toLocaleString()} of {total.toLocaleString()}</span>
      <button aria-label="Next page" disabled={page >= last} onClick={() => onPage(page + 1)}>›</button>
      <button aria-label="Last page" disabled={page >= last} onClick={() => onPage(last)}>»</button>
    </div>
  )
}

function VisitHistory({ icao }) {
  const [page, setPage] = useState(0)
  const params = new URLSearchParams({ icao, limit: PAGE_SIZE, offset: page * PAGE_SIZE })
  const { data, loading, reload } = useReloadableFetch(API_BASE + '/visits?' + params)
  if (loading) return <p>Loading visits…</p>
  if (!data) return <p role="alert">Could not load visits. <button onClick={reload}>Retry</button></p>
  if (!data.total) return <p>No visits recorded.</p>
  return (
    <>
      <h3>Recorded visits · {data.total.toLocaleString()} all time</h3>
      <ol className={s.timeline}>
        {data.items.map((v, i) => (
          <li key={i}>
            <span>{fmtTime(v.start_ts)} – {fmtTime(v.end_ts)}</span>
            <b>{v.callsign || 'No callsign'}</b>
            <span>{v.origin_icao || '—'} → {v.dest_icao || '—'}</span>
            <span>{v.max_altitude == null ? '—' : v.max_altitude.toLocaleString() + ' ft max'}</span>
            <span>{v.msg_count?.toLocaleString() ?? '—'} messages</span>
          </li>
        ))}
      </ol>
      <Pager page={page} total={data.total} onPage={setPage} />
    </>
  )
}

function AircraftRow({ ac, onSelectIcao, watched, watchDisabled, onToggleWatch }) {
  const [open, setOpen] = useState(false)
  const flags = sightingBadges(ac)
  const operator = formatOperator(ac.operator)
  const watchAction = (watched ? 'Unwatch ' : 'Watch ') + ac.icao
  return (
    <>
      <tr className={ac.military ? s.militaryRow : undefined}
        onClick={e => { if (!e.target.closest('button')) onSelectIcao(ac.icao) }}>
        <td className={s.icao}>
          <button className={s.expand} aria-expanded={open} aria-label={'Visit history for ' + ac.icao}
            onClick={() => setOpen(!open)}>{open ? '▾' : '▸'}</button>
          <button className={s.link} onClick={() => onSelectIcao(ac.icao)}>{ac.icao}</button>
          <span className={s.compact}>{[ac.registration, ac.type_code].filter(Boolean).join(' · ')}</span>
        </td>
        <td className={s.registration}>{ac.registration || '—'}</td>
        <td className={s.type_code} title={ac.type_desc}>{ac.type_code || '—'}</td>
        <td className={s.operator} title={operator}>{operator || '—'}</td>
        <td className={s.year}>{ac.year || '—'}</td>
        <td className={s.country}>{ac.country || '—'}</td>
        <td className={s.flags}>
          {flags.length ? flags.map(([label, color]) => (
            <span key={label} className={s.badge} style={{ color, background: color + '20' }}>{label}</span>
          )) : '—'}
        </td>
        <td className={s.first_seen}>{fmtTime(ac.first_seen)}</td>
        <td>{fmtTime(ac.last_seen)}</td>
        <td className={s.sighting_count}>{ac.sighting_count.toLocaleString()}</td>
        <td className={s.absence_seconds}>{fmtGap(ac.absence_seconds)}</td>
        <td>
          <button className={s.star} title={watchAction} aria-label={watchAction} aria-pressed={watched}
            disabled={watchDisabled} onClick={() => onToggleWatch(ac.icao)}>{watched ? '★' : '☆'}</button>
        </td>
      </tr>
      {open && (
        <tr className={s.detail}>
          <td colSpan={Object.keys(COLUMNS).length + 1}>
            <div className={s.facts}>
              <b>{[ac.registration, ac.type_code, ac.type_desc].filter(Boolean).join(' · ')}</b>
              <span>{[operator, ac.country, ac.year].filter(Boolean).join(' · ')}</span>
              <span>First seen {fmtTime(ac.first_seen)}</span>
              <span>Lifetime sessions {ac.sighting_count.toLocaleString()}</span>
              <span>Gap before latest visit {fmtGap(ac.absence_seconds)}</span>
              {ac.type_code && ac.type_count != null && (
                <span>{ac.type_code} all time · {ac.type_count.toLocaleString()} aircraft · {ac.type_flights_count?.toLocaleString() ?? '—'} visits</span>
              )}
            </div>
            <VisitHistory icao={ac.icao} />
          </td>
        </tr>
      )}
    </>
  )
}

function ExportButton({ query, days, disabled }) {
  const [busy, setBusy] = useState(false)
  const [failed, setFailed] = useState(false)
  const controller = useRef(null)
  useEffect(() => () => controller.current?.abort(), [])

  async function download() {
    controller.current = new AbortController()
    setBusy(true)
    setFailed(false)
    try {
      const now = Date.now() / 1000
      const response = await fetch(API_BASE + '?' + query + '&export=1', { signal: controller.current.signal })
      if (!response.ok) throw new Error('Export failed')
      const { items, total } = await response.json()
      if (items.length !== total) throw new Error('Incomplete export')
      const blob = new Blob([sightingsCsv(items, days, now)], { type: 'text/csv;charset=utf-8' })
      const link = document.createElement('a')
      link.download = 'sightings-' + new Date(now * 1000).toISOString().slice(0, 10) + '.csv'
      link.href = URL.createObjectURL(blob)
      link.click()
      setTimeout(() => URL.revokeObjectURL(link.href), 1000)
    } catch (err) {
      if (err.name !== 'AbortError') setFailed(true)
    } finally {
      setBusy(false)
    }
  }
  return (
    <>
      {failed && <span role="alert">Export failed. Try again.</span>}
      <button disabled={disabled || busy} onClick={download}>{busy ? 'Exporting…' : 'Export CSV'}</button>
    </>
  )
}

export default function NotableSightings({
  onSelectIcao, refreshKey, exploreFilters, watchlist, watchBusy, onToggleWatch,
}) {
  const [filters, setFilters] = useState(() => initialFilters(exploreFilters))
  const [page, setPage] = useState(0)
  const [result, setResult] = useState(null)
  const [retry, setRetry] = useState(0)
  const { data: options, loading: loadingOptions, reload } = useReloadableFetch(API_BASE + '/options')
  const { flag, days, search, type_code, sort_col, sort_dir } = filters
  const query = sightingsQuery(filters)
  const watchKey = flag === 'watchlist' ? watchlist?.join(',') : ''
  const request = API_BASE + '?' + query + '&limit=' + PAGE_SIZE + '&offset=' + page * PAGE_SIZE

  useEffect(() => {
    try { sessionStorage.setItem(STORAGE_KEY, JSON.stringify(filters)) } catch { /* storage unavailable */ }
  }, [filters])

  useEffect(() => {
    const controller = new AbortController()
    setResult(null)
    // Coalesce keystrokes. Query state changes immediately, including when an input is cleared.
    const timer = setTimeout(async () => {
      try {
        const response = await fetch(request, { signal: controller.signal })
        if (!response.ok) throw new Error('Sightings request failed')
        const data = await response.json()
        if (controller.signal.aborted) return
        if (page && page * PAGE_SIZE >= data.total) setPage(0)
        else setResult(data)
      } catch (err) {
        if (!controller.signal.aborted) setResult({ error: true })
      }
    }, 180)
    return () => {
      clearTimeout(timer)
      controller.abort()
    }
  }, [request, page, retry, refreshKey, watchKey])

  function update(patch) {
    setFilters(current => ({ ...current, ...patch }))
    setPage(0)
  }

  function handleSort(key) {
    const ascending = key === sort_col ? sort_dir === 'desc' : !['last_seen', 'sighting_count', 'absence_seconds'].includes(key)
    update({ sort_col: key, sort_dir: ascending ? 'asc' : 'desc' })
  }

  const total = result?.total
  return (
    <section className={s.container} aria-label="Sightings">
      <header className={s.header}>
        <h2>Sightings <span aria-live="polite">{total?.toLocaleString()}</span></h2>
        <div className={s.actions}>
          <button onClick={() => { setFilters(DEFAULT_SIGHTINGS); setPage(0) }}>Reset filters</button>
          <ExportButton key={query} query={query} days={days} disabled={!total} />
        </div>
      </header>
      <div className={s.controls}>
        <select aria-label="Aircraft filter" value={flag} onChange={e => update({ flag: e.target.value })}>
          {Object.entries(FLAGS)
            .filter(([key]) => key === flag || !options || options.home_country || !ORIGIN_FLAGS.has(key))
            .map(([key, label]) => <option value={key} key={key}>{label}</option>)}
        </select>
        <input type="search" value={search} maxLength={150} placeholder="ICAO, registration or operator"
          aria-label="Search ICAO, registration or operator" onChange={e => update({ search: e.target.value })} />
        <input type="search" list="notable-type-list" value={type_code} placeholder="Filter by type…"
          aria-label="Filter by type" onChange={e => update({ type_code: e.target.value.toUpperCase() })} />
        <datalist id="notable-type-list">
          {options?.types.map(t => <option key={t} value={t} />)}
        </datalist>
        <div className={s.timeframes} role="group" aria-label="Timeframe">
          {TIMEFRAMES.map(([value, label]) => (
            <button key={label} aria-pressed={days === value} onClick={() => update({ days: value })}>{label}</button>
          ))}
        </div>
      </div>
      <div className={s.chips}>
        {Object.entries(FLEET_FILTERS).map(([key, label]) => filters[key] != null && (
          <button key={key} onClick={() => update({ [key]: null })} title={'Remove ' + label}>
            {label} · {key === 'military' ? (Number(filters[key]) ? 'Military' : 'Civil') : filters[key]} ×
          </button>
        ))}
      </div>
      <div className={s.caption}>
        <span>One row per aircraft · {flag === 'new' ? 'First seen' :
          ['visited', 'returning'].includes(flag) || filters.origin || filters.dest ? 'Visit started' :
          'Last seen'} in timeframe · Local times</span>
        <details>
          <summary>How to read sightings</summary>
          <p>All notable includes military, interesting and rare aircraft, plus aircraft seen once. It omits unidentified civil aircraft.
            Interesting types come from a curated list.
            {options && ' Rare types have fewer than ' + options.rare_threshold + ' aircraft in the registry.'}
            {' '}Seen once means one lifetime session in the aircraft registry. A gap over one hour between sightings starts a new session.</p>
          {options && <p>{options.home_country
            ? 'Home military aircraft are registered in ' + options.home_country + ', and foreign ones elsewhere. Plain Military means the aircraft’s country is not known.'
            : 'Set your home country to tell home and foreign military apart.'}</p>}
          <p>The receiver records a visit when a track ends. One session can include several visits. Returning means a gap over one hour between the latest two recorded visits. Sort Gap to find the longest absences before the latest visit.
            Expand a row for all recorded visits. Select the ICAO to open aircraft details. Use the star to manage your watchlist.</p>
        </details>
      </div>
      {!loadingOptions && !options && <p role="alert">Type suggestions unavailable. <button onClick={reload}>Retry</button></p>}
      <div className={s.mobileSort}>
        <select aria-label="Sort by" value={sort_col} onChange={e => handleSort(e.target.value)}>
          {Object.entries(COLUMNS).map(([key, label]) => <option key={key} value={key}>Sort by {label}</option>)}
        </select>
        <button onClick={() => handleSort(sort_col)}>{sort_dir === 'asc' ? 'Ascending' : 'Descending'}</button>
      </div>
      {!result ? (
        <p className={s.empty} role="status">Loading sightings…</p>
      ) : result.error ? (
        <p className={s.empty} role="alert">Could not load sightings. <button onClick={() => setRetry(retry + 1)}>Retry</button></p>
      ) : !total ? (
        <p className={s.empty}>{flag === 'watchlist' && watchlist?.length === 0
          ? 'Your watchlist is empty. Select a star beside an aircraft to add it.'
          : 'No aircraft match the selected filters.'}</p>
      ) : (
        <>
          <table className={s.table} aria-label="Sightings by aircraft">
            <thead>
              <tr>
                {Object.entries(COLUMNS).map(([key, label]) => (
                  <th key={key} className={s[key]} scope="col"
                    aria-sort={sort_col === key ? (sort_dir === 'asc' ? 'ascending' : 'descending') : undefined}>
                    <button onClick={() => handleSort(key)}>{label}
                      <span aria-hidden="true">{sort_col === key ? (sort_dir === 'asc' ? ' ↑' : ' ↓') : ' ⇅'}</span>
                    </button>
                  </th>
                ))}
                <th scope="col" aria-label="Watchlist">☆</th>
              </tr>
            </thead>
            <tbody>
              {result.items.map(ac => (
                <AircraftRow key={ac.icao} ac={ac} onSelectIcao={onSelectIcao}
                  watched={watchlist?.includes(ac.icao.toUpperCase()) || false}
                  watchDisabled={!watchlist || watchBusy} onToggleWatch={onToggleWatch} />
              ))}
            </tbody>
          </table>
          <Pager page={page} total={total} onPage={setPage} />
        </>
      )}
    </section>
  )
}
