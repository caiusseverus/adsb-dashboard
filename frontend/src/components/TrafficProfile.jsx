import { useMemo } from 'react'
import { DAY, compareWindow, utcDay, utcTime, weekdayProfile, unusualHours } from '../utils/trafficProfile'
import { requestJson } from '../utils/serverError'
import { useResource } from '../utils/useResource'
import { RequestState } from './RequestState'
import styles from '../pages/HistoryPage.module.css'
import { useUrlState } from '../hooks/useUrlState'

const metrics = [
  ['mean', 'Average aircraft'], ['peak', 'Most aircraft'], ['military', 'Average military'],
  ['rate', 'Messages/s'], ['perAircraft', 'Messages/s per aircraft'], ['completeness', 'Time recorded'],
]
const format = n => n == null ? '—' : n.toLocaleString(undefined, { maximumFractionDigits: 1 })

async function readProfile(url, signal) {
  const rows = await requestJson(url, 'GET', undefined, signal)
  if (!Array.isArray(rows)) throw new Error('the answer is not a day of traffic')
  return rows
}

export default function TrafficProfile({ selection, now, onSelect, onReplay }) {
  const [mode, setMode] = useUrlState('against', 'typical', ['typical', '1', '7'])
  const { start, duration } = selection
  const day = utcDay(start)
  const midnight = Math.floor(start / DAY) * DAY
  const refresh = day === utcDay(now) ? Math.floor(now / 300) : 0
  const profile = useResource('/api/history/profile?day=' + day, { refresh, load: readProfile })
  const rows = profile.data
  const { actual, baseline, count } = compareWindow(rows ?? [], start, duration, mode)
  const hours = useMemo(() => Array.from({length: 24}, (_, i) =>
    compareWindow(rows ?? [], midnight + i * 3600, 3600, mode)), [rows, midnight, mode])
  const max = Math.max(1, ...hours.flatMap(h => [h.actual?.mean ?? 0, h.baseline.mean ?? 0]))
  const comparable = actual?.completeness >= 90 && count >= (mode === 'typical' ? 3 : 1)
  const changes = mode === 'typical' ? unusualHours(hours) : []
  const end = start + duration
  return <section className={styles.panel}>
    <div className={styles.controls}>
      <h2>Traffic comparison</h2>
      <input aria-label="UTC date" type="date" value={day} max={utcDay(now)}
        onChange={e => {
          const ts = e.target.valueAsNumber / 1000
          if (Number.isFinite(ts) && ts <= now) onSelect({ start: ts, duration: DAY })
        }} />
      {duration < DAY && <button onClick={() => onSelect({start: midnight, duration: DAY})}>Full day</button>}
      <span>{utcTime(start)}–{end === midnight + DAY ? '24:00' : utcTime(end)} UTC</span>
      <select aria-label="Compare against" value={mode} onChange={e => setMode(e.target.value)}>
        <option value="typical">Usual for this weekday</option>
        <option value="1">Previous day</option><option value="7">Same day last week</option>
      </select>
      <button className={styles.primary} disabled={start >= now} onClick={() => onReplay(selection)}>Replay on map</button>
    </div>
    <RequestState resource={profile} name="the traffic comparison" />
    {rows ? <>
      <div className={styles.metrics}>
        {metrics.map(([key, name]) => {
          const value = actual?.[key], ref = baseline[key]
          const diff = comparable && ref > 0 && value != null ? (value / ref - 1) * 100 : null
          return <div key={key}>
            {name}
            <strong>{format(value)}{key === 'completeness' && actual && '%'}</strong>
            {key === 'completeness' ? (actual?.minutes ?? 0) + ' / ' + duration / 60 + ' min'
              : <>vs {format(ref)} {diff != null && <span>{diff > 0 ? '+' : ''}{format(diff)}%</span>}</>}
          </div>
        })}
      </div>
      {(!actual || !comparable) && <div className={styles.note}>{!actual ? 'No data for this period.' : 'Not enough data to compare.'}</div>}
      <div className={styles.hours}>
        {hours.map((h, i) => {
          const ts = midnight + i * 3600
          const label = utcTime(ts) + ' UTC · ' + format(h.actual?.mean) + ' aircraft · ' +
            (h.actual?.minutes > 0 && h.actual.minutes < 54 ? 'partly recorded · ' : '') + 'usual ' + format(h.baseline.mean)
          return <button key={ts} disabled={ts >= now} title={label} aria-label={label}
            aria-pressed={duration < DAY && start >= ts && start < ts + 3600}
            onClick={() => onSelect({start: ts, duration: 3600})}>
            {h.actual && <i style={{ height: Math.max(2, h.actual.mean * 95 / max) + '%',
              opacity: h.actual.minutes < 54 ? 0.45 : 1 }} />}
            {h.baseline.mean != null && <b style={{bottom: h.baseline.mean * 95 / max + '%'}} />}
            <span>{i % 3 === 0 ? utcTime(ts) : ''}</span>
          </button>
        })}
      </div>
      <div className={styles.note}>Average aircraft per hour · gold: usual · faded: partly recorded · select an hour for details</div>
      {changes.length > 0 && <div className={styles.controls}>
        <span>Unusual hours</span>
        {changes.slice(0, 3).map(({hour, change}) =>
          <button key={hour} onClick={() => onSelect({ start: midnight + hour * 3600, duration: 3600 })}>
            {utcTime(midnight + hour * 3600)} UTC · {change > 0 ? '+' : ''}{format(change)}
          </button>)}
      </div>}
      <Weekdays rows={rows} midnight={midnight} />
    </> : null}
  </section>
}

function Weekdays({ rows, midnight }) {
  const [metric, setMetric] = useUrlState('weekday', 'mean', metrics.slice(0, -1).map(([key]) => key))
  const cells = useMemo(() => weekdayProfile(rows, midnight, metric), [rows, midnight, metric])
  const max = Math.max(1, ...cells.map(cell => cell.value ?? 0))
  const labels = ['Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun']
  return <details className={styles.weekdays}>
    <summary>By weekday · last 28 days</summary>
    <div className={styles.controls}>
      <select value={metric} aria-label="Weekday metric" onChange={e => setMetric(e.target.value)}>
        {metrics.slice(0, -1).map(([key, label]) => <option value={key} key={key}>{label}</option>)}
      </select>
      <span>Hourly median · UTC</span>
    </div>
    <div style={{ overflowX: 'auto' }}>
      <table>
        <thead><tr><th>UTC</th>{cells.slice(0, 24).map((_, i) => <th key={i}>{i}</th>)}</tr></thead>
        <tbody>{labels.map((label, d) => <tr key={label}>
          <th>{label}</th>
          {cells.slice(d * 24, (d + 1) * 24).map(({value, count}, hour) =>
            <td key={hour} title={label + ' ' + hour + ':00 UTC · ' + (count ? format(value) : 'No data')}
              style={{ background: count ? 'rgba(37, 115, 200,' + (.12 + .78 * value / max) + ')' : 'var(--inset)' }}>
              {format(value)}
            </td>)}
        </tr>)}</tbody>
      </table>
    </div>
  </details>
}
