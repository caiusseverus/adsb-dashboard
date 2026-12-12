import { useEffect, useMemo, useState } from 'react'
import { DAY, compareWindow, utcDay, utcTime, weekdayProfile, unusualHours } from '../utils/trafficProfile'
import styles from '../pages/HistoryPage.module.css'

const metrics = [
  ['mean', 'Avg aircraft'], ['peak', 'Peak aircraft'], ['military', 'Avg military'],
  ['rate', 'Messages/s'], ['perAircraft', 'Msg/s per aircraft'], ['completeness', 'Observed time'],
]
const format = n => n == null ? '—' : n.toLocaleString(undefined, { maximumFractionDigits: 1 })

export default function TrafficProfile({ selection, now, onSelect, onReplay }) {
  const [mode, setMode] = useState('typical')
  const [result, setResult] = useState(null)
  const [retry, setRetry] = useState(0)
  const { start, duration } = selection
  const day = utcDay(start)
  const midnight = Math.floor(start / DAY) * DAY
  const refresh = day === utcDay(now) ? Math.floor(now / 300) : 0
  useEffect(() => {
    const controller = new AbortController()
    fetch('/api/history/profile?day=' + day, { signal: controller.signal })
      .then(r => r.ok ? r.json() : Promise.reject())
      .then(rows => {
        if (!Array.isArray(rows)) throw new Error()
        if (!controller.signal.aborted) setResult({ day, rows })
      })
      .catch(() => { if (!controller.signal.aborted) setResult({ day, error: true }) })
    return () => controller.abort()
  }, [day, refresh, retry])

  const rows = result?.day === day ? result.rows : null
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
        <option value="typical">Same weekday · 4-week median</option>
        <option value="1">Previous day</option><option value="7">Previous week</option>
      </select>
      <button className={styles.primary} disabled={start >= now} onClick={() => onReplay(selection)}>Replay on map</button>
    </div>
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
      <div className={styles.note}>
        All traffic · {count} reference {count === 1 ? 'day' : 'days'} with ≥90% observations.
        {!actual ? ' No minute records for this period.' : !comparable ? ' Insufficient coverage for percentage changes.' : ''}
      </div>
      <div className={styles.hours}>
        {hours.map((h, i) => {
          const ts = midnight + i * 3600
          const label = utcTime(ts) + ' UTC · ' + format(h.actual?.mean) + ' aircraft · ' +
            (h.actual?.minutes ?? 0) + '/60 min · baseline ' + format(h.baseline.mean)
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
      <div className={styles.note}>Hourly average aircraft · blue bars show observations, faded below 90%. Gold marks show the baseline. Select an hour or a heatmap cell below to inspect its time window.</div>
      {changes.length > 0 && <div className={styles.controls}>
        <span>Largest departures from weekday median (≥30% and ≥10 aircraft)</span>
        {changes.slice(0, 3).map(({hour, change}) =>
          <button key={hour} onClick={() => onSelect({ start: midnight + hour * 3600, duration: 3600 })}>
            {utcTime(midnight + hour * 3600)} UTC · {change > 0 ? '+' : ''}{format(change)}
          </button>)}
      </div>}
      <Weekdays rows={rows} midnight={midnight} />
    </> : result?.day === day && result.error
      ? <p>Comparison unavailable. <button onClick={() => { setResult(null); setRetry(n => n + 1) }}>Retry</button></p>
      : <p>Loading traffic…</p>}
  </section>
}

function Weekdays({ rows, midnight }) {
  const [metric, setMetric] = useState('mean')
  const cells = useMemo(() => weekdayProfile(rows, midnight, metric), [rows, midnight, metric])
  const max = Math.max(1, ...cells.map(cell => cell.value ?? 0))
  const labels = ['Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun']
  return <details className={styles.weekdays}>
    <summary>Weekday patterns · preceding 28 days</summary>
    <div className={styles.controls}>
      <select value={metric} aria-label="Weekday metric" onChange={e => setMetric(e.target.value)}>
        {metrics.slice(0, -1).map(([key, label]) => <option value={key} key={key}>{label}</option>)}
      </select>
      <span>Hourly median · UTC · ≥54 observed minutes per hour · brighter cells indicate higher values</span>
    </div>
    <div style={{ overflowX: 'auto' }}>
      <table>
        <thead><tr><th>UTC</th>{cells.slice(0, 24).map((_, i) => <th key={i}>{i}</th>)}</tr></thead>
        <tbody>{labels.map((label, d) => <tr key={label}>
          <th>{label}</th>
          {cells.slice(d * 24, (d + 1) * 24).map(({value, count}, hour) =>
            <td key={hour} title={label + ' ' + hour + ':00 UTC · ' + count + ' samples · ' + format(value)}
              style={{ background: count ? 'rgba(37, 115, 200,' + (.12 + .78 * value / max) + ')' : '#0d1117' }}>
              {format(value)}
            </td>)}
        </tr>)}</tbody>
      </table>
    </div>
  </details>
}
