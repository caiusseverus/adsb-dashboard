import { useEffect, useMemo, useState } from 'react'
import { altitudeRuns, replayPoints, utcClock } from '../utils/events'
import { fmtAlt } from '../utils/format'
import { closestApproach } from '../utils/closestApproach'
import EventMap from './EventMap'
import styles from './EventsPage.module.css'
import { BG, LINE } from '../utils/theme'

const colors = ['#79c0ff', '#ff918c']

export default function EventTracks({ event, tracks }) {
  const [cursor, setCursor] = useState(null)
  const [playing, setPlaying] = useState(false)
  const [mapOpen, setMapOpen] = useState(false)
  const displayTracks = useMemo(() => replayPoints(tracks), [tracks])
  const aircraft = useMemo(() => [event.icao, event.threat_icao].filter(Boolean).map((icao, i) => {
    const points = displayTracks.filter(p => p.icao === icao)
    const fixes = points.filter(p => Number.isFinite(p.lat) && Number.isFinite(p.lon))
    return { icao, points, fixes, color: colors[i] }
  }), [displayTracks, event.icao, event.threat_icao])
  const change = event.squawk && event.next_squawk ? event.code_change_ts ?? event.ts_last : null
  const changeLabel = event.code_change_ts != null ? 'Changed to ' + event.next_squawk : 'Last ' + event.squawk
  const stages = event.stages || []
  const cpa = useMemo(() => {
    if (event.squawk || !event.threat_icao || event.icao === event.threat_icao) return null
    return closestApproach(tracks.filter(p => p.icao === event.icao), tracks.filter(p => p.icao === event.threat_icao))
  }, [tracks, event.icao, event.threat_icao, event.squawk])
  const first = Math.min(event.ts - 1, tracks[0]?.ts ?? event.ts)
  const last = Math.max(event.ts + 1, change ?? event.ts, ...stages.map(s => s.ts), tracks.at(-1)?.ts ?? event.ts)
  const at = cursor ?? event.ts
  useEffect(() => {
    if (!playing) return
    if (at >= last) { setPlaying(false); return }
    const timer = setTimeout(() => setCursor(Math.min(last, at + Math.max(1, (last - first) / 160))), 100)
    return () => clearTimeout(timer)
  }, [playing, at, first, last])
  if (!tracks.length) return <p>No track recorded.</p>
  const current = new Map(aircraft.map(a => [
    a.icao, a.points.findLast(p => p.ts <= at && at - p.ts < 15),
  ]))
  const altitudes = tracks.map(p => p.altitude).filter(Number.isFinite)
  const low = Math.floor((Math.min(...altitudes) - 100) / 500) * 500
  const high = Math.ceil((Math.max(...altitudes) + 100) / 500) * 500
  const x = ts => 64 + 616 * (ts - first) / (last - first)
  // Stack nearby stage numbers so even rapid reversals remain legible.
  const lanes = []
  const markers = stages.map(stage => {
    const left = x(stage.ts)
    let lane = lanes.findIndex(end => end + 24 <= left)
    if (lane < 0) lane = lanes.length
    lanes[lane] = left
    return { left, top: -12 - lane * 22, stage }
  })
  const stacked = change != null && x(change) - x(event.ts) < 90
  const extra = lanes.length * 22 + (stacked ? 18 : 0)
  const y = alt => 154 - (alt - low) * 128 / (high - low)
  const fixes = aircraft.flatMap(a => a.fixes)
  const origin = fixes[0]
  const east = p => (p.lon - origin.lon) * Math.cos(origin.lat * Math.PI / 180) * 60
  const north = p => (p.lat - origin.lat) * 60
  const extent = Math.max(0.25, ...fixes.map(p => Math.max(Math.abs(east(p)), Math.abs(north(p)))))
  const px = p => 120 + 100 * east(p) / extent
  const py = p => 120 - 100 * north(p) / extent
  return <div className={styles.tracks}>
    <div className={styles.toolbar}>
      <strong>Track replay</strong>
      {aircraft.map(a => <span key={a.icao} style={{ color: a.color }}>{!event.squawk && (a.icao === event.icao ? 'Advised ' : 'Other aircraft ')}{a.icao} · {fmtAlt(current.get(a.icao)?.altitude)}</span>)}
      <button onClick={() => {
        if (at >= last || cursor === null) setCursor(first)
        setPlaying(!playing)
      }}>{playing ? 'Pause' : 'Play'}</button>
      <button onClick={() => { setPlaying(false); setCursor(null) }}>Go to event</button>
      {change != null && <button onClick={() => { setPlaying(false); setCursor(change) }}>
        {changeLabel} · {utcClock(change)} UTC
      </button>}
      {fixes.length > 0 && <button aria-expanded={mapOpen} onClick={() => setMapOpen(!mapOpen)}>
        {mapOpen ? 'Hide map' : 'Show map'}
      </button>}
    </div>
    {!event.squawk && <div>
      {cpa ? <div className={styles.toolbar}>
        <strong>Estimated closest approach</strong>
        <button onClick={() => { setPlaying(false); setCursor(cpa.ts) }}>{utcClock(cpa.ts)} UTC</button>
        <span>{cpa.distance.toFixed(2)} nm direct · {cpa.horizontal.toFixed(2)} nm horizontal · {Math.round(cpa.vertical)} ft vertical</span>
      </div> : <strong>Closest approach: not enough data</strong>}
      {cpa && <p>Estimate; gaps in reception may hide a closer pass.</p>}
    </div>}
    <div className={styles.charts}>
      {!!altitudes.length ? <svg viewBox={`0 ${-extra} 700 ${185 + extra}`} role="img" aria-label="Altitude in feet by time, with event marker">
        {[low, (low + high) / 2, high].map(alt => <g key={alt}>
          <text x="54" y={y(alt) + 4} textAnchor="end">{alt}</text>
          <path d={'M64 ' + y(alt) + 'h616'} stroke={LINE} />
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
        <text x={x(event.ts)} y="13" textAnchor="middle" fill="#ecc46b">{event.squawk || 'ACAS'}</text>
        {change != null && <g>
          <title>{changeLabel} · {utcClock(change)} UTC</title>
          <line x1={x(change)} x2={x(change)} y1="17" y2="155" stroke="#64dcab" strokeDasharray="5 3" />
          <text x={Math.min(666, x(change))} y={stacked ? -5 : 13} textAnchor="middle" fill="#64dcab">
            {event.code_change_ts != null ? '→ ' + event.next_squawk : 'Last ' + event.squawk}
          </text>
        </g>}
        {markers.map(({ left, top, stage }, i) => <g key={i}>
          <title>{event.icao} · {utcClock(stage.ts)} · {stage.ra_description}</title>
          <path d={`M${left} ${top}V0 M${left} 17V155`} stroke="#ecc46b" strokeDasharray="5 3" />
          <circle cx={left} cy={top} r="10" fill="#ecc46b" />
          <text x={left} y={top + 4} textAnchor="middle" fill={BG}>{i + 1}</text>
        </g>)}
        {cursor !== null && <line x1={x(at)} x2={x(at)} y1="20" y2="155" stroke="#fff" />}
        <text x="64" y="177">{utcClock(first)}</text>
        <text x="680" y="177" textAnchor="end">{utcClock(last)}</text>
      </svg> : <p>No altitude recorded.</p>}
      {!!fixes.length && <svg viewBox="0 0 240 240" role="img" aria-label="Local position plot, north up">
        <path d="M120 10V230M10 120H230" stroke={LINE} />
        <text x="114" y="14">N</text>
        <text x="8" y="234">Edge: {extent.toFixed(1)} nm</text>
        {aircraft.map(a => <g key={a.icao} fill={a.color}>
          {a.fixes.map(p => <circle key={p.ts} cx={px(p)} cy={py(p)}
            r={current.get(a.icao) === p ? 5 : 2} opacity={p.ts <= at ? 1 : 0.35} />)}
        </g>)}
      </svg>}
    </div>
    {mapOpen && fixes.length > 0 && <EventMap aircraft={aircraft} at={at} />}
    <div className={styles.scrubber}>
      <output style={{ left: `clamp(4rem, ${100 * (at - first) / (last - first)}%, 100% - 4rem)` }}>
        {utcClock(at)} UTC
      </output>
      <input type="range" aria-valuetext={utcClock(at) + ' UTC'} aria-label="Replay time" min={first} max={last} step="any" value={at}
        onChange={e => { setPlaying(false); setCursor(Number(e.target.value)) }} />
    </div>
  </div>
}
