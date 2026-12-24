import { useCallback, useEffect, useRef, useState } from 'react'
import { formatOperator } from '../utils/formatOperator'
import { fmtAlt, fmtDateTime, fmtPeriod, fmtSpan } from '../utils/format'
import { describeCategory } from '../utils/typeCategory'
import { useResource } from '../utils/useResource'
import Pager, { PAGE_SIZE } from './Pager'
import { RequestState, Updated } from './RequestState'
import {
  DEFAULT_SIGHTINGS, FLEET_FILTERS, sightingBadges, sightingsCsv, sightingsQuery,
} from '../utils/sightings'
import s from './NotableSightings.module.css'
import { useUrlValues } from '../hooks/useUrlState'

const API_BASE = '/api/history/notable'

const FLAGS = {
  all: 'All notable', all_aircraft: 'All aircraft', watchlist: 'Watchlist',
  new: 'New', returning: 'Returning', visited: 'Visited',
  interesting: 'Interesting', rare: 'Rare', unique_sighting: 'Seen once',
  military: 'Military', foreign_military: 'Foreign military', home_military: 'Home military',
  unknown_military: 'Military, country unknown', registered: 'Registration known', unregistered: 'Registration unknown',
}
// These need the home country.
const ORIGIN_FLAGS = new Set(['foreign_military', 'home_military', 'unknown_military'])
const TIMEFRAMES = [[1, '24h'], [7, '7d'], [30, '30d'], [90, '90d'], [null, 'All']]
const COLUMNS = {
  icao: 'ICAO', registration: 'Registration', type_code: 'Type', operator: 'Operator',
  year: 'Year', country: 'Country', flags: 'Flags', first_seen: 'First seen',
  last_seen: 'Last seen', sighting_count: 'Times seen', absence_seconds: 'Away for',
}

// Named in the address as here, which is how Fleet opens this page with its filters. Those that
// only Fleet sets are text, and absent unless set.
const DEFAULTS = { ...DEFAULT_SIGHTINGS, ...Object.fromEntries(Object.keys(FLEET_FILTERS).map(key => [key, null])), page: 0 }
const CHOICES = {
  flag: Object.keys(FLAGS), days: TIMEFRAMES.map(([days]) => days),
  sort_col: Object.keys(COLUMNS), sort_dir: ['asc', 'desc'],
}

function VisitHistory({ icao }) {
  const [page, setPage] = useState(0)
  const params = new URLSearchParams({ icao, limit: PAGE_SIZE, offset: page * PAGE_SIZE })
  const visits = useResource(API_BASE + '/visits?' + params)
  const { data } = visits
  if (!data) return <RequestState resource={visits} name="visits" />
  if (!data.total) return <p>No visits recorded.</p>
  return (
    <>
      <h3>{data.total.toLocaleString()} {data.total === 1 ? 'visit' : 'visits'}</h3>
      <ol className={s.timeline}>
        {data.items.map((v, i) => (
          <li key={i}>
            <span>{fmtSpan(v.start_ts, v.end_ts)}</span>
            <b>{v.callsign || 'No callsign'}</b>
            <span>{v.origin_icao || '—'} → {v.dest_icao || '—'}</span>
            <span>{v.max_altitude == null ? '—' : 'up to ' + fmtAlt(v.max_altitude)}</span>
            <span>{v.msg_count?.toLocaleString() ?? '—'} messages</span>
          </li>
        ))}
      </ol>
      <Pager page={page} total={data.total} onPage={setPage} label="Visits" />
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
        <td className={s.first_seen}>{fmtDateTime(ac.first_seen)}</td>
        <td>{fmtDateTime(ac.last_seen)}</td>
        <td className={s.sighting_count}>{ac.sighting_count.toLocaleString()}</td>
        <td className={s.absence_seconds}>{fmtPeriod(ac.absence_seconds)}</td>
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
              <span>First seen {fmtDateTime(ac.first_seen)}</span>
              <span>Seen {ac.sighting_count === 1 ? 'once' : ac.sighting_count.toLocaleString() + ' times'}</span>
              {ac.absence_seconds != null && <span>Away for {fmtPeriod(ac.absence_seconds)} before the latest visit</span>}
              {ac.type_code && ac.type_count != null && (
                <span>{ac.type_code}: {ac.type_count.toLocaleString()} aircraft, {ac.type_flights_count?.toLocaleString() ?? '—'} visits</span>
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
  onSelectIcao, refreshKey, watchlist, watchBusy, onToggleWatch,
}) {
  const [filters, setFilters] = useUrlValues(DEFAULTS, CHOICES)
  const [refresh, setRefresh] = useState(0)
  const lists = useResource(API_BASE + '/options')
  const options = lists.data
  const { flag, days, search, type_code, sort_col, sort_dir, page } = filters
  const setPage = useCallback(next => setFilters({ page: next }), [setFilters])
  const query = sightingsQuery(filters)
  const watchKey = flag === 'watchlist' ? watchlist?.join(',') : ''
  const request = API_BASE + '?' + query + '&limit=' + PAGE_SIZE + '&offset=' + page * PAGE_SIZE

  // Coalesce keystrokes. The request changes immediately, including when an input is cleared.
  const result = useResource(request, { delayMs: 180, refresh: [refresh, refreshKey, watchKey].join('|') })
  // The page asked for can lie past the end once aircraft leave the selection.
  const pastEnd = page > 0 && page * PAGE_SIZE >= result.data?.total
  useEffect(() => { if (pastEnd) setPage(0) }, [pastEnd, setPage])

  // Only the choices whose names do not say it all.
  const meanings = {
    all: 'Military, interesting and rare aircraft, and those seen once',
    returning: 'Back after more than an hour away',
    interesting: 'Of a type on the list of interesting types',
    rare: options && `Of a type with fewer than ${options.rare_threshold} aircraft recorded`,
    home_military: options?.home_country && `Registered in ${options.home_country}`,
  }
  const update = patch => setFilters({ ...patch, page: 0 })

  function handleSort(key) {
    const ascending = key === sort_col ? sort_dir === 'desc' : !['last_seen', 'sighting_count', 'absence_seconds'].includes(key)
    update({ sort_col: key, sort_dir: ascending ? 'asc' : 'desc' })
  }

  const total = result.data?.total
  return (
    <section className={s.container} aria-label="Sightings">
      <header className={s.header}>
        <h1>Sightings <span aria-live="polite">{total?.toLocaleString()}</span></h1>
        <div className={s.actions}>
          <Updated at={result.at} onRefresh={() => setRefresh(n => n + 1)} />
          <button onClick={() => setFilters(DEFAULTS)}>Clear filters</button>
          <ExportButton key={query} query={query} days={days} disabled={!total} />
        </div>
      </header>
      <div className={s.controls}>
        <select aria-label="Aircraft filter" value={flag} onChange={e => update({ flag: e.target.value })}>
          {Object.entries(FLAGS)
            .filter(([key]) => key === flag || !options || options.home_country || !ORIGIN_FLAGS.has(key))
            .map(([key, label]) => <option value={key} key={key} title={meanings[key]}>{label}</option>)}
        </select>
        <input type="search" value={search} maxLength={150} placeholder="ICAO, registration or operator"
          aria-label="Search ICAO, registration or operator" onChange={e => update({ search: e.target.value })} />
        <input type="search" list="notable-type-list" value={type_code} placeholder="Type"
          aria-label="Filter by type" onChange={e => update({ type_code: e.target.value.toUpperCase() })} />
        <datalist id="notable-type-list">
          {options?.types.map(t => <option key={t} value={t} />)}
        </datalist>
        <div className={s.timeframes} role="group" aria-label="Period">
          {TIMEFRAMES.map(([value, label]) => (
            <button key={label} aria-pressed={days === value} onClick={() => update({ days: value })}>{label}</button>
          ))}
        </div>
      </div>
      <div className={s.chips}>
        {Object.entries(FLEET_FILTERS).map(([key, label]) => filters[key] != null && (
          <button key={key} onClick={() => update({ [key]: null })} title={'Remove ' + label}>
            {label} · {key === 'military' ? (Number(filters[key]) ? 'Military' : 'Civil') : key === 'type_category' ? describeCategory(filters[key]) : filters[key]} ×
          </button>
        ))}
      </div>
      {meanings[flag] && <p className={s.caption}>{meanings[flag]}.</p>}
      {flag === 'military' && options && !options.home_country &&
        <p className={s.caption}>Set your home country to tell home and foreign military apart.</p>}
      <div className={s.mobileSort}>
        <select aria-label="Sort by" value={sort_col} onChange={e => handleSort(e.target.value)}>
          {Object.entries(COLUMNS).map(([key, label]) => <option key={key} value={key}>Sort by {label}</option>)}
        </select>
        <button onClick={() => handleSort(sort_col)}>{sort_dir === 'asc' ? 'Ascending' : 'Descending'}</button>
      </div>
      <RequestState resource={result} name="sightings" />
      {!result.data ? null : !total ? (
        <p className={s.empty}>{flag === 'watchlist' && watchlist?.length === 0
          ? 'Your watchlist is empty. Select a star beside an aircraft to add it.'
          : 'No aircraft match these filters.'}</p>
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
              {result.data.items.map(ac => (
                <AircraftRow key={ac.icao} ac={ac} onSelectIcao={onSelectIcao}
                  watched={watchlist?.includes(ac.icao.toUpperCase()) || false}
                  watchDisabled={!watchlist || watchBusy} onToggleWatch={onToggleWatch} />
              ))}
            </tbody>
          </table>
          <Pager page={page} total={total} onPage={setPage} label="Sightings" />
        </>
      )}
    </section>
  )
}
