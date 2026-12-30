import { useMemo, useEffect, useRef, useState } from 'react'
import L from 'leaflet'
import 'leaflet/dist/leaflet.css'
import { darkTiles } from '../utils/mapTiles'
import { replaySegments } from '../utils/coverageReplay'
import SkyView from './SkyView'
import { replayFix, skyReplayFrame } from '../utils/mapReplay'
import { CATEGORIES, flaggedCategory } from '../utils/category'
import { utcDay, utcTime } from '../utils/trafficProfile'
import styles from './MapPage.module.css'
import { useUrlState } from '../hooks/useUrlState'
import { wholeNumber } from '../utils/address'
import { requestJson } from '../utils/serverError'
import { within } from '../utils/timed'
import { closeMap } from '../utils/closeMap'
import { formatOperator } from '../utils/formatOperator'

const REPLAY_LEGEND = ['military', 'mlat', 'interesting', 'civil'].map(key => CATEGORIES[key])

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
  const duration = Math.min(period.duration - hour * 3600, 3600)   // the last hour may be a part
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
      closeMap(view)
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
    const url = '/api/coverage/timelapse?start_ts=' + (start - 180) + '&end_ts=' + (start + duration + 180)
    within(60_000, controller.signal, signal => requestJson(url, 'GET', undefined, signal))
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
          .on('click', () => setSelected(was => was === icao ? null : icao)).addTo(map.current)
        markers.current.set(icao, marker)
      }
      const chosen = icao === selected
      // The text goes in before the label is placed, which is by its width.
      const label = marker.getTooltip()?.getContent() ?? document.createElement('span')
      label.textContent =
        [icao, type_code, formatOperator(operator), fix.altitude.toLocaleString() + ' ft'].filter(Boolean).join(' · ')
      marker.setLatLng(fix)
      const { color } = CATEGORIES[flaggedCategory(track, fix.mlat)]
      marker.setStyle({ color: chosen ? '#fff' : color, fillColor: color, weight: chosen ? 3 : 1 }).setRadius(chosen ? 8 : 5)
      // The chosen aircraft keeps its label open.
      if (marker.getTooltip()?.options.permanent !== chosen) {
        marker.unbindTooltip().bindTooltip(label, { permanent: chosen, direction: 'top', offset: [0, -8] })
        if (chosen) marker.bringToFront()
      }
    }
    for (const [icao, marker] of markers.current) {
      if (!visible.has(icao)) {
        marker.remove()
        markers.current.delete(icao)
      }
    }
    setCount(visible.size)
  }, [runs, second, receiver, sky, selected])

  return <div className={styles.page}>
    <div className={styles.toolbar}>
      <strong>Replay · {utcDay(start)}</strong>
      {period.duration > 3600 && <select aria-label="Replay hour UTC" value={hour}
        onChange={e => setHour(Number(e.target.value))}>
        {Array.from({ length: Math.ceil(period.duration / 3600) }, (_, i) => <option key={i} value={i}>{utcTime(period.start + i * 3600)} UTC</option>)}
      </select>}
      <button disabled={!active} onClick={() => {
        if (second >= duration) setSecond(0)
        setPlaying(!playing)
      }}>{playing ? 'Pause' : 'Play'}</button>
      <select aria-label="Replay speed" value={speed} onChange={e => setSpeed(+e.target.value)}>
        {[1, 10, 30, 60, 120].map(v => <option key={v} value={v}>{v}×</option>)}
      </select>
      <input type="range" style={{flex: 1, minWidth: 100}} aria-label="Replay time" min="0" max={duration}
        step="0.1" value={second} disabled={!active} onChange={e => { setPlaying(false); setSecond(+e.target.value) }} />
      <time>{new Date((start + second) * 1000).toISOString().slice(11, 19)} UTC</time>
      <button onClick={() => onView(sky ? 'map' : 'sky')}>
        {sky ? 'Map replay' : 'Sky replay'}
      </button>
      <button onClick={onHistory}>History</button>
      <button data-kind="primary" onClick={onLive}>{sky ? 'Live sky' : 'Live map'}</button>
    </div>
    {sky ? <SkyView snapshot={frame} replay selectedIcao={selected}
      onSelectIcao={icao => setSelected(icao === selected ? null : icao)} />
      : <div className={styles.mapWrap} ref={mount} />}
    <div className={styles.toolbar}>
      {runs === null ? 'Loading…' : !sky && !receiver ? 'Receiver location not set. Replay needs it.'
        : runs === false ? <>Could not load the replay. <button onClick={() => setRetry(n => n + 1)}>Retry</button></>
        : !runs.length ? 'No flights recorded in this period.'
        : !sky && <>{count} aircraft{REPLAY_LEGEND.map(({ label, color }) =>
          <span key={label} className={styles.legendItem}><span style={{ color }}>●</span> {label}</span>)}</>}
    </div>
  </div>
}
