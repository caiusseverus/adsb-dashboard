import { useMemo, useEffect, useRef, useState } from 'react'
import L from 'leaflet'
import 'leaflet/dist/leaflet.css'
import { darkTiles } from '../utils/mapTiles'
import { replaySegments } from '../utils/coverageReplay'
import SkyView from './SkyView'
import { replayFix, skyReplayFrame } from '../utils/mapReplay'
import { utcDay, utcTime } from '../utils/trafficProfile'
import styles from './MapPage.module.css'
import { useUrlState } from '../hooks/useUrlState'
import { wholeNumber } from '../utils/address'

export default function ReplayMap({ window: period, receiver, onLive, onHistory, sky, onView }) {
  const [hour, setHour] = useUrlState('replay-hour', 0, text => wholeNumber(text) * 3600 < period.duration ? Number(text) : undefined)
  const [retry, setRetry] = useState(0)
  const [speed, setSpeed] = useState(30)
  const [playing, setPlaying] = useState(false)
  const [second, setSecond] = useState(0)
  const [runs, setRuns] = useState(null)
  const [count, setCount] = useState(0)
  const mount = useRef(null)
  const map = useRef(null)
  const markers = useRef(new Map())
  const start = period.start + hour * 3600
  const duration = Math.min(period.duration, 3600)
  const [selected, setSelected] = useState(null)
  const active = !!runs?.length && (sky || !!receiver)
  const frame = useMemo(() => sky ? skyReplayFrame(runs || [], second + 180, 180) : null,
    [sky, runs, second])

  useEffect(() => {
    if (!receiver || sky) return
    const view = L.map(mount.current, { preferCanvas: true }).setView(receiver, 7)
    L.tileLayer(darkTiles.url, darkTiles.options).addTo(view)
    L.circleMarker(receiver, { radius: 5, color: '#fff' }).bindTooltip('Receiver').addTo(view)
    map.current = view
    const observer = new ResizeObserver(() => view.invalidateSize())
    observer.observe(mount.current)
    return () => {
      observer.disconnect()
      view.remove()
      markers.current.clear()
      map.current = null
    }
  }, [receiver, sky])

  useEffect(() => {
    const controller = new AbortController()
    setRuns(null)
    setPlaying(false)
    setSecond(0)
    // Include nearby samples for interpolation across hour boundaries.
    fetch('/api/coverage/timelapse?start_ts=' + (start - 180) + '&end_ts=' + (start + duration + 180),
      { signal: controller.signal })
      .then(r => r.ok ? r.json() : Promise.reject())
      .then(data => {
        if (controller.signal.aborted) return
        const segments = data.tracks.flatMap(t => replaySegments(t, data.max_range_nm || Infinity))
          .filter(t => t.points[0][0] < duration + 180 && t.points.at(-1)[0] >= 180)
        setRuns(segments)
        if (segments.length) setSecond(Math.max(0, Math.min(...segments.map(t => t.points[0][0])) - 180))
      })
      .catch(() => { if (!controller.signal.aborted) setRuns(false) })
    return () => controller.abort()
  }, [start, duration, retry])

  useEffect(() => {
    if (!playing || !active) return
    const timer = setInterval(() => setSecond(s => Math.min(duration, s + speed / 10)), 100)
    return () => clearInterval(timer)
  }, [playing, speed, active, duration])
  useEffect(() => { if (second >= duration) setPlaying(false) }, [second, duration])

  useEffect(() => {
    if (!map.current) return
    const visible = new Set()
    for (const track of runs || []) {
      const fix = replayFix(track.points, second + 180, receiver)
      if (!fix) continue
      const { icao, type_code, operator } = track
      visible.add(icao)
      let marker = markers.current.get(icao)
      if (!marker) {
        marker = L.circleMarker(fix, { radius: 5, weight: 1, fillOpacity: .9 })
          .bindTooltip(document.createElement('span')).addTo(map.current)
        markers.current.set(icao, marker)
      }
      marker.setLatLng(fix)
      marker.setStyle({color: fix.mlat ? '#e3b341' : '#58a6ff'})
      marker.getTooltip().getContent().textContent =
        [icao, type_code, operator, fix.altitude + ' ft'].filter(Boolean).join(' · ')
    }
    for (const [icao, marker] of markers.current) {
      if (!visible.has(icao)) {
        marker.remove()
        markers.current.delete(icao)
      }
    }
    setCount(visible.size)
  }, [runs, second, receiver, sky])

  return <div className={styles.page}>
    <div className={styles.toolbar}>
      <strong>Replay · {utcDay(start)}</strong>
      {period.duration > 3600 && <select className={styles.btn} aria-label="Replay hour UTC" value={hour}
        onChange={e => setHour(Number(e.target.value))}>
        {Array.from({length: 24}, (_, i) => <option key={i} value={i}>{utcTime(period.start + i * 3600)} UTC</option>)}
      </select>}
      <button className={styles.btn} disabled={!active} onClick={() => {
        if (second >= duration) setSecond(0)
        setPlaying(!playing)
      }}>{playing ? 'Pause' : 'Play'}</button>
      <select className={styles.btn} aria-label="Replay speed" value={speed} onChange={e => setSpeed(+e.target.value)}>
        {[1, 10, 30, 60, 120].map(v => <option key={v} value={v}>{v}×</option>)}
      </select>
      <input type="range" style={{flex: 1, minWidth: 100}} aria-label="Replay time" min="0" max={duration}
        step="0.1" value={second} disabled={!active} onChange={e => { setPlaying(false); setSecond(+e.target.value) }} />
      <time>{new Date((start + second) * 1000).toISOString().slice(11, 19)} UTC</time>
      <button className={styles.btn} onClick={() => onView(sky ? 'map' : 'sky')}>
        {sky ? 'Map replay' : 'Sky replay'}
      </button>
      <button className={styles.btn} onClick={onHistory}>History</button>
      <button className={styles.btnActive} onClick={onLive}>{sky ? 'Live sky' : 'Live map'}</button>
    </div>
    {sky ? <SkyView snapshot={frame} replay selectedIcao={selected}
      onSelectIcao={icao => setSelected(icao === selected ? null : icao)} />
      : <div className={styles.mapWrap} ref={mount} />}
    <div className={styles.toolbar}>
      {!sky && !receiver ? 'Waiting for the receiver location…' : runs === null ? 'Loading tracks…'
        : runs === false ? <button className={styles.btn} onClick={() => setRetry(n => n + 1)}>Track request failed · Retry</button>
        : !runs.length ? 'No usable recorded tracks in this window.'
        : sky ? 'Recorded positions · Interpolated between fixes · Click an aircraft to highlight its pass'
        : count + ' aircraft · Blue for direct positions, gold for MLAT · Interpolated between recorded fixes'}
    </div>
  </div>
}
