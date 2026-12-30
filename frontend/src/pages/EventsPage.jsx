import { Fragment, useEffect, useMemo, useState, useRef } from 'react'
import { EMERGENCY_SQUAWKS } from '../utils/squawks'
import { DAY, utcDay } from '../utils/trafficProfile'
import { formatOperator } from '../utils/formatOperator'
import { fmtAlt } from '../utils/format'
import {
  duration, eventCsv, eventReader, eventStatus, eventTimeline, fmtDuration,
  isCandidate, selectEvents, timestamp, utcClock,
} from '../utils/events'
import Pager, { PAGE_SIZE } from '../components/Pager'
import { RequestState } from '../components/RequestState'
import { useResource } from '../utils/useResource'
import EventTracks from './EventTracks'
import GpsEvents from './GpsEvents'
import styles from './EventsPage.module.css'
import { useUrlState } from '../hooks/useUrlState'
import { wholeNumber } from '../utils/address'

const PERIODS = { 1: '24h', 7: '7d', 30: '30d', 90: '90d', 365: '1y', custom: 'Custom' }
const SQUAWKS = { '7700': 'General emergency', '7600': 'Radio failure', '7500': 'Hijack' }
const ADVISORIES = { confirmed: 'All ACAS', corrective: 'Corrective', preventive: 'Preventive' }
const COLORS = { '7700': '#ff918c', '7600': '#ecc46b', '7500': '#cda9ff',
  confirmed: '#79c0ff', corrective: '#ff918c', preventive: '#cda9ff' }

function Faults({ data }) {
  const faults = [
    !data.running && 'Event recording has stopped. Restart the dashboard.',
    data.running && data.last_error && `Events are not being saved: ${data.last_error}.`,
    (!data.last_message_ts || Date.now() / 1000 - data.last_message_ts > 60)
      && 'No messages from the receiver for over a minute.',
  ].filter(Boolean)
  return faults.map(text => <p key={text} role="alert" className={styles.fault}>{text}</p>)
}

// For debug mode.
function Recorder({ data }) {
  const facts = {
    Input: data.ingest_mode, 'Last message': timestamp(data.last_message_ts), 'Last squawk': timestamp(data.last_squawk_ts),
    'Last ACAS': timestamp(data.last_acas_ts), 'Last write': timestamp(data.last_write_ts),
    Queued: data.pending_writes, 'Write failures': data.write_failures,
    ...Object.fromEntries(Object.entries(data.counters || {}).map(([name, count]) => [name.replaceAll('_', ' '), count.toLocaleString('en-GB')])),
  }
  return <details className={styles.health}>
    <summary>Recorder diagnostics</summary>
    <dl className={styles.facts}>
      {Object.entries(facts).map(([name, value]) => <Fragment key={name}><dt>{name}</dt><dd>{value ?? '—'}</dd></Fragment>)}
    </dl>
  </details>
}

function Summary({ rows, options, filter, onFilter }) {
  const keys = Object.keys(options)
  return (options === SQUAWKS ? keys.reverse() : keys).map(key => {
    const count = rows ? selectEvents(rows, key, '', 'ts', false).length : '—'
    const label = options[key]
    return <button key={key} style={{ '--accent': COLORS[key] }}
      aria-pressed={filter === key} disabled={!rows}
      onClick={() => onFilter(filter === key ? 'confirmed' : key)}>
      <span>{SQUAWKS[key] && key + ' '}{label}</span>
      <strong>{count}</strong>
    </button>
  })
}

// Wide enough to press on a phone.
const MOST_BARS = window.matchMedia('(max-width: 700px)').matches ? 12 : 31

function Timeline({ bins, selected, setSelected }) {
  const max = Math.max(1, ...bins.map(bin => bin.squawks + bin.acas))
  const [highlight, setHighlight] = useState(null)
  const current = bins[highlight] || selected
  const title = bin => timestamp(bin.start) + ' → ' + timestamp(bin.end) +
    ' UTC · ' + bin.squawks + ' squawks · ' + bin.acas + ' ACAS'
  return <div className={styles.timeline}>
    <div className={styles.toolbar}>
      <strong>Activity</strong>
      <span className={styles.legend}>Squawks</span>
      <span className={styles.legend}>ACAS</span>
      {current && <span>{title(current)}</span>}
      {selected && <button onClick={() => setSelected(null)}>Show whole period</button>}
    </div>
    <div className={styles.bars} onMouseLeave={() => setHighlight(null)}>
      {bins.map((bin, i) => <button key={bin.key} aria-label={title(bin)}
        aria-pressed={bin.start === selected?.start} disabled={!bin.squawks && !bin.acas}
        onFocus={() => setHighlight(i)} onBlur={() => setHighlight(null)}
        onMouseEnter={() => setHighlight(i)}
        onClick={() => setSelected(bin.start === selected?.start ? null : bin)}>
        <span style={{ height: (100 * bin.acas / max) + '%' }} />
        <span style={{ height: (100 * bin.squawks / max) + '%' }} />
      </button>)}
    </div>
    <div className={styles.ends}><span>{timestamp(bins[0].start)}</span><span>{timestamp(bins.at(-1).end)}</span></div>
  </div>
}

function Aircraft({ event, threat, onSelectIcao }) {
  const icao = threat ? event.threat_icao : event.icao
  const reg = threat ? event.threat_reg : event.registration
  return icao ? <button className={styles.aircraft} title="Open aircraft"
    onClick={e => { e.stopPropagation(); onSelectIcao?.({ icao, visitTs: event.ts }) }}>
    {icao}{reg && <small>{reg}</small>}
  </button> : '—'
}

function Badge({ event }) {
  const key = event.squawk || (event.ra_corrective ? 'corrective' : 'preventive')
  return <span className={styles.badge} style={{ '--accent': COLORS[key] }}>
    {event.squawk || event.ra_description || ADVISORIES[key]}
  </span>
}

function ActiveEvents({ rows, onSelectIcao }) {
  return rows.filter(event => event.status === 'active').map(event =>
    <div key={(event.squawk || 'ra') + event.id} className={styles.active}>
      <strong>● Active</strong>
      <Badge event={event} />
      <Aircraft event={event} onSelectIcao={onSelectIcao} />
      <span>{[event.callsign, event.altitude != null && fmtAlt(event.altitude)].filter(Boolean).join(' · ')}</span>
      <span>Started {timestamp(event.ts)}</span>
      <span>Last heard {timestamp(event.ts_last)}</span>
      <span>{event.observations} reports</span>
    </div>)
}

function EventDetail({ event, refresh, debug }) {
  const kind = event.squawk ? 'squawks' : 'acas'
  const recent = event.status === 'active' || Date.now() / 1000 - (event.code_change_ts || event.ts_last || event.ts) < 150
  const context = useResource('/api/' + kind + '/context/' + event.id, { refresh: recent ? refresh : 0, timeoutMs: 12000 })
  const facts = {
    'First heard': timestamp(event.ts), 'Last heard': timestamp(event.ts_last),
    Source: event.source, Reports: event.observations, 'Aircraft type': event.type_code,
    Operator: formatOperator(event.operator), Country: event.country,
    ...(event.squawk ? {
      ...(event.code_change_ts != null && { 'Code changed': timestamp(event.code_change_ts) }),
      'Previous code': event.previous_squawk, 'Next code': event.next_squawk, 'Emergency status': event.emergency,
    } : {
      'Aircraft advised': [event.icao, event.registration].filter(Boolean).join(' · '),
      'Other aircraft': [event.threat_icao, event.threat_reg].filter(Boolean).join(' · ') || 'Unknown',
      'Sensitivity level': event.sensitivity_level, 'More than one aircraft': event.mte == null ? null : event.mte ? 'Yes' : 'No',
      'Other aircraft type': event.threat_type_code,
      'Other aircraft altitude': fmtAlt(event.threat_alt), 'Other aircraft range': event.threat_range_nm == null ? null : event.threat_range_nm + ' nm',
      ...(debug && { 'Reported threat': event.raw_threat_icao, 'Advisory bits': event.ara_bits, 'Complement bits': event.rac_bits }),
    }),
  }
  return <div className={styles.detail}>
    <dl className={styles.facts}>
      {Object.entries(facts).map(([key, value]) =>
        <Fragment key={key}><dt>{key}</dt><dd>{value ?? '—'}</dd></Fragment>)}
    </dl>
    {!!event.stages?.length && <><strong>Advisories for {event.icao}</strong><ol className={styles.stages}>
      {event.stages.map((stage, i) => <li key={i}><time>{utcClock(stage.ts)}</time> {stage.ra_description}</li>)}
    </ol></>}
    <RequestState resource={context} name="the track" />
    {context.data && <EventTracks event={event} tracks={context.data.tracks || []} />}
  </div>
}

function exportEvents(rows, kind) {
  const link = document.createElement('a')
  link.href = URL.createObjectURL(new Blob([eventCsv(rows)], { type: 'text/csv;charset=utf-8' }))
  link.download = kind + '-' + utcDay(Date.now() / 1000) + '.csv'
  link.click()
  setTimeout(() => URL.revokeObjectURL(link.href), 1000)
}

const SQUAWK_COLUMNS = { ts: 'First seen', squawk: 'Code', icao: 'Aircraft', callsign: 'Callsign',
  altitude: 'Altitude', duration: 'Duration', status: 'Status' }
const ACAS_COLUMNS = { ts: 'First seen', ra_description: 'Advisory', icao: 'Aircraft', callsign: 'Callsign', threat_icao: 'Other aircraft',
  altitude: 'Altitude', duration: 'Duration', status: 'Status' }
const isoDate = text => /^\d{4}-\d\d-\d\d$/.test(text) && Date.parse(text) ? text : undefined

function History({ kind, resource, rows, filter, onFilter, onSelectIcao, refresh, debug }) {
  const squawks = kind === 'squawks'
  const title = squawks ? 'Emergency squawks' : 'ACAS advisories'
  const [query, setQuery] = useUrlState(kind + '-search', '')
  const [page, setPage] = useUrlState(kind + '-page', 0)
  const [expanded, setExpanded] = useUrlState(kind + '-open', null, wholeNumber)
  const [sort, setSort] = useUrlState(kind + '-sort', 'ts', Object.keys(squawks ? SQUAWK_COLUMNS : ACAS_COLUMNS))
  const [ascending, setAscending] = useUrlState(kind + '-ascending', false)
  const columns = squawks ? SQUAWK_COLUMNS : ACAS_COLUMNS
  const matches = useMemo(() => selectEvents(rows || [], filter, query, sort, ascending), [rows, filter, query, sort, ascending])
  const start = Math.max(0, Math.min(page, Math.ceil(matches.length / PAGE_SIZE) - 1)) * PAGE_SIZE
  const candidates = rows?.filter(isCandidate).length
  const changeSort = key => {
    setAscending(sort === key ? !ascending : key !== 'ts')
    setSort(key)
    setPage(0)
  }
  // A new search or filter starts from the first page.
  const shown = filter + ' ' + query
  const before = useRef(shown)
  useEffect(() => {
    if (before.current === shown) return
    before.current = shown
    setPage(0)
    setExpanded(null)
  }, [shown, setPage, setExpanded])
  return <section id={kind} className={styles.history}>
    <div className={styles.toolbar}>
      <h2>{title} <span>{rows ? matches.length : '—'}</span></h2>
      <select aria-label={title + ' filter'} value={filter} onChange={e => onFilter(e.target.value)}>
        <option value="confirmed">Confirmed</option>
        <option value="active">Active</option>
        {squawks ? Object.entries(EMERGENCY_SQUAWKS).reverse().map(([code, label]) =>
          <option key={code} value={code}>{code} · {label}</option>)
          : <><option value="corrective">Corrective</option><option value="preventive">Preventive</option></>}
        <option value="unconfirmed">Unconfirmed ({candidates ?? '—'})</option>
      </select>
      <input type="search" value={query} placeholder="Search aircraft…"
        aria-label={'Search ' + title} onChange={e => setQuery(e.target.value)} />
      <select className={styles.mobileSort} aria-label={'Sort ' + title} value={sort} onChange={e => changeSort(e.target.value)}>
        {Object.entries(columns).map(([key, label]) => <option key={key} value={key}>{label}</option>)}
      </select>
      <button className={styles.mobileSort} onClick={() => changeSort(sort)}>{ascending ? 'Ascending' : 'Descending'}</button>
      <button disabled={!matches.length} onClick={() => exportEvents(matches, kind)}>Export CSV</button>
    </div>
    {candidates > 0 && filter !== 'unconfirmed' && <button className={styles.candidates}
      onClick={() => onFilter('unconfirmed')}>Show {candidates} unconfirmed</button>}
    {filter === 'unconfirmed' && <p>Reported once; may be a decoding error.</p>}
    <RequestState resource={resource} name={title.toLowerCase().replace('acas', 'ACAS')} />
    {!rows ? null : !matches.length ?
      <div className={styles.empty}>
        {!rows.length ? 'No events in this period.' : <>No matches.
          <button onClick={() => { setQuery(''); onFilter('confirmed') }}>Reset filters</button></>}
      </div> : <>
      <table aria-label={title}>
        <thead><tr>
          {Object.entries(columns).map(([key, label]) =>
            <th key={key} aria-sort={key === sort ? ascending ? 'ascending' : 'descending' : 'none'}>
              <button onClick={() => changeSort(key)}>{label}{key === sort && (ascending ? ' ↑' : ' ↓')}</button>
            </th>)}
          <th>Details</th>
        </tr></thead>
        <tbody>
          {matches.slice(start, start + PAGE_SIZE).map(event => {
            const open = expanded === event.id
            const toggle = () => setExpanded(open ? null : event.id)
            return <Fragment key={event.id}>
              <tr className={styles.entry} onClick={toggle} data-open={open}>
                <td><time>{utcDay(event.ts)} <small>{utcClock(event.ts)}</small></time></td>
                <td><Badge event={event} /><small>{SQUAWKS[event.squawk] || (event.ra_corrective ? 'Corrective' : 'Preventive')}</small></td>
                <td data-label="Aircraft"><Aircraft event={event} onSelectIcao={onSelectIcao} /></td>
                <td data-label="Callsign" className={styles.callsign}>{event.callsign || '—'}<small>{event.type_code}</small></td>
                {!squawks && <td data-label="Other aircraft"><Aircraft event={event} threat onSelectIcao={onSelectIcao} /></td>}
                <td data-label="Altitude">{fmtAlt(event.altitude)}</td>
                <td data-label="Duration">{fmtDuration(duration(event))}</td>
                <td data-label="Status" className={event.status === 'active' ? styles.good : ''}>{eventStatus(event)}</td>
                <td><button aria-expanded={open} aria-label={'Details for ' + event.icao + ' ' + timestamp(event.ts)}
                  onClick={e => { e.stopPropagation(); toggle() }}>{open ? 'Close −' : 'Details +'}</button></td>
              </tr>
              {open && <tr><td colSpan={Object.keys(columns).length + 1}>
                <EventDetail event={event} refresh={refresh} debug={debug} />
              </td></tr>}
            </Fragment>
          })}
        </tbody>
      </table>
      <Pager page={start / PAGE_SIZE} total={matches.length} onPage={setPage} label={title} />
    </>}
  </section>
}

export default function EventsPage({ onSelectIcao, debugMode }) {
  const [period, setPeriod] = useUrlState('period', '30', Object.keys(PERIODS))
  const [now, setNow] = useState(() => Math.floor(Date.now() / 1000))
  const [fromChosen, setFrom] = useUrlState('from', '', isoDate)
  const from = fromChosen || utcDay(now - 7 * DAY)
  const [toChosen, setTo] = useUrlState('to', '', isoDate)
  const to = toChosen || utcDay(now)
  const [selected, chooseInterval] = useUrlState('at', null, wholeNumber)
  const setSelected = bin => chooseInterval(bin?.start ?? null)
  const [code, setCode] = useUrlState('squawks', 'confirmed', ['confirmed', 'active', 'unconfirmed', ...Object.keys(EMERGENCY_SQUAWKS)])
  const [ra, setRa] = useUrlState('acas', 'confirmed', ['confirmed', 'active', 'unconfirmed', 'corrective', 'preventive'])
  const [refresh, setRefresh] = useState(0)
  const reload = () => {
    setNow(Math.floor(Date.now() / 1000))
    setRefresh(n => n + 1)
  }
  const reads = useRef([])
  useEffect(() => {
    // Reading again would break off a read under way, and a slow one would then never end.
    const update = () => { if (!document.hidden && !reads.current.some(read => read.waiting())) reload() }
    const timer = setInterval(update, 15000)
    document.addEventListener('visibilitychange', update)
    return () => {
      clearInterval(timer)
      document.removeEventListener('visibilitychange', update)
    }
  }, [])
  const custom = period === 'custom'
  const start = custom ? Date.parse(from) / 1000 : now + 1 - Number(period) * DAY
  const end = custom ? Math.min(now + 1, Date.parse(to) / 1000 + DAY) : now + 1
  const valid = end > start && start >= now - 365 * DAY && (!custom || to <= utcDay(now))
  // The chosen days in full, so that the address stays the same as time goes on.
  const range = custom ? 'start=' + start + '&end=' + (Date.parse(to) / 1000 + DAY) : 'days=' + period
  const [readSquawks] = useState(() => eventReader())
  const [readAcas] = useState(() => eventReader())
  const health = useResource('/api/events/health', { refresh, timeoutMs: 12000 })
  const sq = useResource(valid ? '/api/squawks/events?' + range : null, { refresh, timeoutMs: 30000, load: readSquawks })
  const ac = useResource(valid ? '/api/acas/events?' + range : null, { refresh, timeoutMs: 30000, load: readAcas })
  const gps = useResource(valid ? '/api/gps/events?' + range : null, { refresh, timeoutMs: 30000 })
  reads.current = [health, sq, ac, gps]
  const bins = useMemo(() => valid && sq.data && ac.data
    ? eventTimeline(sq.data, ac.data, start, end, MOST_BARS) : null, [sq.data, ac.data, start, end, valid])
  const interval = selected && bins?.find(bin => bin.key <= selected && selected < bin.end)
  const windowRows = rows => rows?.filter(e => e.ts >= (interval?.start ?? start) && e.ts < (interval?.end ?? end))
  const squawks = windowRows(sq.data)
  const acas = windowRows(ac.data)
  const updated = Math.min(sq.at, ac.at, gps.at) / 1000
  return <main className={styles.page}>
    <div className={styles.toolbar}>
      <h1>Events <small>UTC</small></h1>
      {Number.isFinite(updated) && <span>Updated {utcClock(updated)}</span>}
      <button onClick={reload}>Refresh</button>
      <div className={styles.periods}>
        {Object.entries(PERIODS).map(([value, label]) =>
          <button key={value} aria-pressed={value === period}
            onClick={() => { setPeriod(value); setSelected(null) }}>{label}</button>)}
      </div>
    </div>
    {custom && <div className={styles.toolbar}>
      <label>From <input type="date" value={from} min={utcDay(now - 364 * DAY)} max={to}
        onChange={e => { setFrom(e.target.value); setSelected(null) }} /></label>
      <label>To <input type="date" value={to} min={from} max={utcDay(now)}
        onChange={e => { setTo(e.target.value); setSelected(null) }} /></label>
    </div>}
    {health.data && !health.error && <Faults data={health.data} />}
    {debugMode && health.data && <Recorder data={health.data} />}
    <ActiveEvents rows={[...(sq.data || []), ...(ac.data || [])]} onSelectIcao={onSelectIcao} />
    {!valid ? <p role="alert">Choose dates within the last year, with From before To.</p> : <>
      <div className={styles.summary}>
        <Summary rows={squawks} options={SQUAWKS} filter={code} onFilter={setCode} />
        <Summary rows={acas} options={ADVISORIES} filter={ra} onFilter={setRa} />
      </div>
      {bins && <Timeline bins={bins} selected={interval} setSelected={setSelected} />}
      {selected && !bins && <button onClick={() => setSelected(null)}>Show whole period</button>}
      <History key={period + (interval?.key || "") + from + to + "sq"} kind="squawks" resource={sq} rows={squawks} filter={code} onFilter={setCode}
        onSelectIcao={onSelectIcao} refresh={refresh} debug={debugMode} />
      <History key={period + (interval?.key || "") + from + to + "ra"} kind="acas" resource={ac} rows={acas} filter={ra} onFilter={setRa}
        onSelectIcao={onSelectIcao} refresh={refresh} debug={debugMode} />
      <GpsEvents resource={gps} start={start} interval={interval} onSelectIcao={onSelectIcao} />
    </>}
  </main>
}
