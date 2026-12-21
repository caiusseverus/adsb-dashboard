import { useMemo, useSyncExternalStore } from 'react'
import L from 'leaflet'
import { createPollingStore } from '../hooks/pollingStore'
import { SERIES } from '../utils/radarPosition'
import { radarLabel } from '../utils/radarList'
import { radarSpread } from '../utils/radarEllipses'
import styles from './RadarListPanel.module.css'

const symbols = { roll20: '●', roll100: '◆', geomed: '▲', kalman: '■', hourly: '★', qualityKalman: '⬟' }
const inactive = { subscribe: () => () => {}, current: () => null }
const latest = createPollingStore('/api/radar/positions', 60000, data => ({
  rows: new Map(data.positions.map(row => [row.id, row])),
}), {})

export function useMapPositions(method, trailId) {
  const store = method === 'roll20' ? inactive : latest
  const snapshot = useSyncExternalStore(store.subscribe, store.current)
  const trail = useMemo(() => trailId == null ? inactive : createPollingStore(
    `/api/radar/tracks/${trailId}/comparison?hours=0&recent=true`, 60000,
    data => ({ points: data.points.slice(-20) }), {},
  ), [trailId])
  const history = useSyncExternalStore(trail.subscribe, trail.current)
  return useMemo(() => ({ ...snapshot, history }), [snapshot, history])
}

// Keep the live baseline even between database saves. A missing shadow
// estimate must not move a marker to a pin or make that radar disappear.
export function mapCentres(radar, rows) {
  return { ...rows?.get(radar.id)?.positions, roll20: [radar.lat, radar.lon] }
}

export function mapPoints(radar, method, rows) {
  const centres = mapCentres(radar, rows)
  return method === 'compare' ? Object.values(centres) : [centres[method] ?? centres.roll20]
}

export function drawComparison(layer, radar, centres, method, select, showFits, history, shown) {
  const compare = method === 'compare'
  if (shown && showFits) {
    for (const fit of radarSpread(radar)?.fits ?? []) {
      L.circleMarker([fit.lat, fit.lon], {
        radius: 3, weight: 1, color: '#93dfed', fillOpacity: .75, interactive: false,
      }).addTo(layer)
    }
  }
  for (const [key, label, color] of SERIES) {
    if (!centres[key] || (!compare && method !== key)) continue
    if (shown) {
      if (radar.pin) {
        L.polyline([[radar.pin.lat, radar.pin.lon], centres[key]], {
          color, weight: 1.5, dashArray: '4 5', interactive: false,
        }).addTo(layer)
      }
      const segments = []
      let last
      for (const sample of history?.points ?? []) {
        if (!sample.positions?.[key]) {
          last = null
          continue
        }
        if (!last || sample.n !== last.n + 1 || sample.ts - last.ts > 7200) segments.push([])
        segments.at(-1).push(sample.positions[key])
        last = sample
      }
      if (segments.length) L.polyline(segments, { color, weight: 2, interactive: false }).addTo(layer)
    }
    if (key === 'roll20' || !compare) continue
    const marker = L.marker(centres[key], {
      icon: L.divIcon({
        className: styles.methodMarker,
        iconSize: [16, 16],
        html: `<span style="color:${color}">${symbols[key]}</span>`,
      }),
      title: `${radarLabel(radar)} · ${label}`,
      keyboard: shown, zIndexOffset: shown ? 500 : 0,
    })
    marker.bindTooltip(marker.options.title).on('click', () => select(radar)).addTo(layer)
  }
}

export function PositionControls({ method, setMethod, snapshot, shown, radars, showFits, setShowFits, trails, setTrails, zoom }) {
  const row = shown && snapshot.rows?.get(shown.id)
  const missing = radars.filter(r => r.confirmed && !snapshot.rows?.has(r.id)).length
  const compare = method === 'compare'
  return (
    <div className={styles.mapControls}>
      <label>Map position
        <select value={method} onChange={event => setMethod(event.target.value)}>
          {SERIES.map(([key, label]) => <option key={key} value={key}>{label}</option>)}
          <option value="compare">Compare all methods</option>
        </select>
      </label>
      <span>Display only · pins and timing unchanged</span>
      {method !== 'roll20' && <>
        {snapshot.failed ? <span role="status">Estimates unavailable · {snapshot.rows ? 'showing last download' : 'using rolling 20'}</span>
          : !snapshot.rows ? <span role="status">Loading estimates…</span>
            : missing > 0 && <span>{missing} confirmed without estimates · rolling 20 only</span>}
        {shown && <button type="button" onClick={() => zoom([...mapPoints(shown, method, snapshot.rows),
          ...(shown.pin ? [[shown.pin.lat, shown.pin.lon]] : [])])}>Zoom to estimates</button>}
        {shown && <label><input type="checkbox" checked={showFits} onChange={e => setShowFits(e.target.checked)} /> Recent fits</label>}
        {row && <label><input type="checkbox" checked={trails} onChange={e => setTrails(e.target.checked)} /> Trails</label>}
        {snapshot.history?.failed && <span role="status">Trail update failed</span>}
        <div className={styles.methodKey}>
          {SERIES.filter(([key]) => compare || method === key).map(([key, label, color]) => {
            const point = shown && mapCentres(shown, snapshot.rows)[key]
            const text = <><span style={{ color }}>{symbols[key]}</span> {label}</>
            return point
              ? <a key={key} target="_blank" rel="noreferrer" href={`https://www.google.com/maps?q=${point.join(',')}&t=k&z=17`}
                  title={`Open ${radarLabel(shown)} on satellite imagery · ${point.join(', ')}`}>{text} ↗</a>
              : <span key={key}>{text}</span>
          })}
          <span>○ Pin</span>
          {shown ? <span>{radarLabel(shown)} · IID {shown.iid} · track {shown.id} · {row
            ? `${row.n} recorded fits · ${new Date(row.ts * 1000).toLocaleString()}`
            : 'rolling 20 only'}</span> : <span>Select a radar for details</span>}
        </div>
      </>}
    </div>
  )
}
