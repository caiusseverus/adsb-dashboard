import { useEffect, useMemo, useRef, useState } from 'react'
import L from 'leaflet'
import 'leaflet/dist/leaflet.css'
import { closeMap } from '../utils/closeMap'
import { darkTiles } from '../utils/mapTiles'
import { useResource } from '../utils/useResource'
import { fmtClock, fmtSpan } from '../utils/format'
import { RequestState } from '../components/RequestState'
import { useUrlState } from '../hooks/useUrlState'
import { bandLabel, column, days, emptyReason, heights, heightToShow, speedColour, speedLabel, SPEEDS,
  temperatureText, windText } from '../utils/wind'
import styles from './WindPage.module.css'

const POLL_MS = 60_000
const LABEL_ZOOM = 6  // further out the figures would run into each other

function arrowIcon({ from, speed, temperature, weak }, chosen, labels) {
  const colour = speedColour(speed)
  return L.divIcon({
    className: `${styles.place}${weak ? ` ${styles.weak}` : ''}${chosen ? ` ${styles.chosen}` : ''}`,
    iconSize: labels ? [64, 72] : [32, 32],
    html: `<svg viewBox="-12 -12 24 24" width="32" height="32" aria-hidden="true">
      <g transform="rotate(${from})" stroke="${colour}" fill="none" stroke-width="2.4" stroke-linecap="round" stroke-linejoin="round">
        ${speed ? '<path d="M0 -10V10M-5 4L0 10L5 4"/>' : '<circle r="4"/>'}</g></svg>
      ${labels ? `<span>${speed} kt</span><small>${temperatureText(temperature)}</small>` : ''}`,
  })
}

function PlacePanel({ place, cells, cellSize, bandFt, height, onHeight, onClose }) {
  const rows = column(cells, place.lat, place.lon)
  const degrees = (value, [plus, minus]) => `${Math.abs(value)}° ${value < 0 ? minus : plus}`
  return (
    <aside className={styles.panel} aria-label="Wind at the chosen place">
      <div className={styles.panelHead}>
        <h2>Around {degrees(place.lat + cellSize[0] / 2, 'NS')}, {degrees(place.lon + cellSize[1] / 2, 'EW')}</h2>
        <button type="button" data-kind="text" onClick={onClose}>Close</button>
      </div>
      {rows.length === 0 ? <p>No aircraft gave a wind here in this half hour.</p> : (
        <table className={styles.table}>
          <thead><tr><th>Height, ft</th><th>Wind from</th><th>Temp.</th><th>Aircraft</th></tr></thead>
          <tbody>{rows.map(row => (
            <tr key={row.height} className={row.weak ? styles.weakRow : undefined} aria-current={row.height === height || undefined}>
              <td><button type="button" data-kind="text" title={bandLabel(row.height, bandFt)}
                onClick={() => onHeight(row.height)}>{row.height.toLocaleString('en-GB')}</button></td>
              <td>{windText(row)}</td>
              <td>{temperatureText(row.temperature)}</td>
              <td>{row.aircraft}{row.weak && <span title="Less certain"> ?</span>}</td>
            </tr>
          ))}</tbody>
        </table>
      )}
      {rows.some(row => row.weak) && (
        <p>? Less certain: fewer than three aircraft, or all flying the same way with none crossing nearby.</p>
      )}
    </aside>
  )
}

export default function WindPage() {
  const mountRef = useRef(null)
  const mapRef = useRef(null)
  const layerRef = useRef(null)
  const fittedRef = useRef(false)
  const [labels, setLabels] = useState(true)
  const [place, setPlace] = useState(null)
  const [chosenHeight, setHeight] = useUrlState('height', -1)  // -1 is the best covered
  const [at, setAt] = useUrlState('at', 0)  // 0 is the latest

  const wind = useResource(at ? `/api/wind?ts=${at}` : '/api/wind', { pollMs: at ? 0 : POLL_MS })
  const history = useResource('/api/wind/times', { refresh: at ? 0 : wind.data?.ts ?? 0, key: 'wind times' })
  // While another half hour is being read the old one stays on the map.
  const shownRef = useRef(null)
  if (wind.data) shownRef.current = wind.data
  const data = wind.data ?? (wind.error ? null : shownRef.current)

  const list = useMemo(() => heights(data?.cells ?? []), [data])
  const height = heightToShow(list, chosenHeight)
  const byDay = useMemo(() => days(history.data?.times ?? []), [history.data])
  const now = at || data?.ts
  const day = byDay.find(entry => entry.times.includes(now))
  const all = history.data?.times ?? []
  const index = all.indexOf(now)
  const latest = all.length > 0 && index === all.length - 1
  const go = ts => setAt(ts === all.at(-1) ? 0 : ts)

  useEffect(() => {
    const map = L.map(mountRef.current, { center: [30, 0], zoom: 2, minZoom: 2, maxZoom: 11 })
    L.tileLayer(darkTiles.url, darkTiles.options).addTo(map)
    layerRef.current = L.layerGroup().addTo(map)
    map.on('zoomend', () => setLabels(map.getZoom() >= LABEL_ZOOM))
    const observer = new ResizeObserver(() => map.invalidateSize({ pan: false }))
    observer.observe(mountRef.current)
    mapRef.current = map
    return () => {
      observer.disconnect()
      closeMap(map)
      mapRef.current = null
      fittedRef.current = false
    }
  }, [])

  const receiver = data?.receiver
  const [lat, lon] = receiver ?? []
  useEffect(() => {
    if (lat == null) return
    if (!fittedRef.current) {
      mapRef.current.setView([lat, lon], 7)
      fittedRef.current = true
    }
    const marker = L.circleMarker([lat, lon], { radius: 5, color: '#0b0c10', weight: 2, fillColor: '#d29922', fillOpacity: 1 })
      .bindTooltip('Receiver').addTo(mapRef.current)
    return () => { marker.remove() }
  }, [lat, lon])

  useEffect(() => {
    const layer = layerRef.current
    if (!data) return
    const [high, wide] = data.cell
    for (const cell of data.cells) {
      if (cell.height !== height) continue
      const chosen = place?.lat === cell.lat && place?.lon === cell.lon
      const words = `Wind from ${windText(cell)}, ${temperatureText(cell.temperature)}, ${cell.aircraft} aircraft${cell.weak ? ', less certain' : ''}`
      L.marker([cell.lat + high / 2, cell.lon + wide / 2], { icon: arrowIcon(cell, chosen, labels), title: words, alt: words })
        .on('click', () => setPlace({ lat: cell.lat, lon: cell.lon }))
        .addTo(layer)
    }
    return () => { layer.clearLayers() }
  }, [data, height, place, labels])

  const empty = data && !at ? emptyReason(data, fmtClock) : null

  return (
    <div className={styles.page}>
      <div className={styles.toolbar}>
        <h1 className={styles.title}>Wind</h1>
        {height !== null && (
          <label>Height{' '}
            <select value={height} onChange={event => setHeight(Number(event.target.value))}>
              {list.map(entry => (
                <option key={entry.height} value={entry.height}>
                  {bandLabel(entry.height, data.band_ft)} · {entry.places} {entry.places === 1 ? 'place' : 'places'}
                </option>
              ))}
            </select>
          </label>
        )}
        {day && (
          <>
            <label>Day{' '}
              <select value={day.day} onChange={event => go(byDay.find(entry => entry.day === event.target.value).times.at(-1))}>
                {byDay.map(entry => <option key={entry.day}>{entry.day}</option>)}
              </select>
            </label>
            <div className={styles.steps}>
              <button type="button" aria-label="Earlier half hour" disabled={index <= 0} onClick={() => go(all[index - 1])}>‹</button>
              <input type="range" aria-label="Time of day" min={0} max={day.times.length - 1} value={day.times.indexOf(now)}
                aria-valuetext={fmtClock(now)} disabled={day.times.length < 2}
                onChange={event => go(day.times[Number(event.target.value)])} />
              <button type="button" aria-label="Later half hour" disabled={index < 0 || latest} onClick={() => go(all[index + 1])}>›</button>
              <button type="button" aria-pressed={!at} onClick={() => setAt(0)}>Latest</button>
            </div>
          </>
        )}
        {data?.ts > 0 && <span className={styles.when}>{fmtSpan(data.ts, data.ts + data.length_s)}</span>}
        {(!data || wind.error) && <RequestState resource={wind} name="the wind" />}
        {history.error && <RequestState resource={history} name="the times on record" />}
      </div>

      {empty && <p className={styles.empty} role="status">{empty}</p>}
      {data && at > 0 && data.cells.length === 0 && <p className={styles.empty} role="status">No wind on record for this half hour.</p>}

      <div className={styles.body}>
        <div className={styles.mapWrap} ref={mountRef} />
        {place && data && (
          <PlacePanel place={place} cells={data.cells} cellSize={data.cell} bandFt={data.band_ft} height={height}
            onHeight={setHeight} onClose={() => setPlace(null)} />
        )}
      </div>

      <div className={styles.legend}>
        <span>Arrows point where the wind blows to. Speed in knots:</span>
        {SPEEDS.map(([least, colour], i) => (
          <span key={least} className={styles.key}><i style={{ background: colour }} />{speedLabel(i)}</span>
        ))}
        <span className={styles.key}><i className={styles.weakKey} />faint: less certain</span>
        <span>Worked out from aircraft, half hour by half hour. Select an arrow for every height there.</span>
      </div>
    </div>
  )
}
