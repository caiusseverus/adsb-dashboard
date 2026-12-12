import { useEffect, useState } from 'react'
import { altitudeRuns, utcClock } from '../utils/events'
import { fmtAlt } from '../utils/format'
import styles from './EventsPage.module.css'

const colors = ['#79c0ff', '#ff918c']

export default function EventTracks({ event, tracks }) {
  const [cursor, setCursor] = useState(null)
  const [playing, setPlaying] = useState(false)
  const first = Math.min(event.ts - 1, tracks[0]?.ts ?? event.ts)
  const last = Math.max(event.ts + 1, tracks.at(-1)?.ts ?? event.ts)
  const at = cursor ?? event.ts
  useEffect(() => {
    if (!playing) return
    if (at >= last) { setPlaying(false); return }
    const timer = setTimeout(() => setCursor(Math.min(last, at + Math.max(1, (last - first) / 160))), 100)
    return () => clearTimeout(timer)
  }, [playing, at, first, last])
  if (!tracks.length) return <p>No track samples available for this event.</p>
  const aircraft = [event.icao, event.threat_icao].filter(Boolean).map((icao, i) => {
    const points = tracks.filter(p => p.icao === icao)
    const current = points.findLast(p => p.ts <= at && at - p.ts < 15)
    return { icao, points, current, color: colors[i] }
  })
  const altitudes = tracks.map(p => p.altitude).filter(Number.isFinite)
  const low = Math.floor((Math.min(...altitudes) - 100) / 500) * 500
  const high = Math.ceil((Math.max(...altitudes) + 100) / 500) * 500
  const x = ts => 64 + 616 * (ts - first) / (last - first)
  const y = alt => 154 - (alt - low) * 128 / (high - low)
  const fixes = tracks.filter(p => Number.isFinite(p.lat) && Number.isFinite(p.lon))
  const origin = fixes[0]
  const east = p => (p.lon - origin.lon) * Math.cos(origin.lat * Math.PI / 180) * 60
  const north = p => (p.lat - origin.lat) * 60
  const extent = Math.max(0.25, ...fixes.map(p => Math.max(Math.abs(east(p)), Math.abs(north(p)))))
  const px = p => 120 + 100 * east(p) / extent
  const py = p => 120 - 100 * north(p) / extent
  return <div className={styles.tracks}>
    <div className={styles.toolbar}>
      <strong>Track replay</strong>
      {aircraft.map(a => <span key={a.icao} style={{ color: a.color }}>{a.icao} · {fmtAlt(a.current?.altitude)}</span>)}
      <button onClick={() => {
        if (at >= last || cursor === null) setCursor(first)
        setPlaying(!playing)
      }}>{playing ? 'Pause' : 'Play'}</button>
      <button onClick={() => { setPlaying(false); setCursor(null) }}>Event time</button>
      <time>{utcClock(at)} UTC</time>
    </div>
    <div className={styles.charts}>
      {!!altitudes.length ? <svg viewBox="0 0 700 185" role="img" aria-label="Altitude in feet by time, with event marker">
        {[low, (low + high) / 2, high].map(alt => <g key={alt}>
          <text x="54" y={y(alt) + 4} textAnchor="end">{alt}</text>
          <path d={'M64 ' + y(alt) + 'h616'} stroke="#303e4c" />
        </g>)}
        {aircraft.map(a => <g key={a.icao} fill={a.color}>
          {altitudeRuns(a.points).map((run, i) => <polyline key={i} fill="none" stroke={a.color}
            strokeWidth="2" points={run.map(p => x(p.ts) + ',' + y(p.altitude)).join(' ')} />)}
          {a.points.filter(p => Number.isFinite(p.altitude)).map(p =>
            <circle key={p.ts} cx={x(p.ts)} cy={y(p.altitude)} r="3">
              <title>{a.icao} · {utcClock(p.ts)} · {fmtAlt(p.altitude)}</title>
            </circle>)}
        </g>)}
        <line x1={x(event.ts)} x2={x(event.ts)} y1="17" y2="155" stroke="#ecc46b" strokeDasharray="5 3" />
        <text x={x(event.ts)} y="13" textAnchor="middle" fill="#ecc46b">{event.squawk || 'RA'}</text>
        {cursor !== null && <line x1={x(at)} x2={x(at)} y1="20" y2="155" stroke="#fff" />}
        <text x="64" y="177">{utcClock(first)}</text>
        <text x="680" y="177" textAnchor="end">{utcClock(last)}</text>
      </svg> : <p>No altitude samples available.</p>}
      {!!fixes.length && <svg viewBox="0 0 240 240" role="img" aria-label="Local position plot, north up">
        <path d="M120 10V230M10 120H230" stroke="#303e4c" />
        <text x="114" y="14">N</text>
        <text x="8" y="234">{extent.toFixed(1)} nm from centre to grid edge</text>
        {aircraft.map(a => <g key={a.icao} fill={a.color}>
          {fixes.filter(p => p.icao === a.icao).map(p => <circle key={p.ts} cx={px(p)} cy={py(p)}
            r={a.current === p ? 5 : 2} opacity={p.ts <= at ? 1 : 0.35} />)}
        </g>)}
      </svg>}
    </div>
    <input type="range" aria-label="Replay time" min={first} max={last} step="any" value={at}
      onChange={e => { setPlaying(false); setCursor(Number(e.target.value)) }} />
    <p>Observed positions only. The yellow line marks first reception. Readouts use fixes from the preceding 15 seconds.</p>
  </div>
}
