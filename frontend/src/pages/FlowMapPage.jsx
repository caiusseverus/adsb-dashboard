import { useEffect, useRef } from 'react'
import L from 'leaflet'
import 'leaflet/dist/leaflet.css'
import { streetTiles } from '../utils/mapTiles'
import { requestJson } from '../utils/serverError'
import { useResource } from '../utils/useResource'
import { RequestState } from '../components/RequestState'
import styles from './FlowMapPage.module.css'
import { useUrlState } from '../hooks/useUrlState'

async function readFlow(url, signal) {
  const data = await requestJson(url, 'GET', undefined, signal)
  if (data.error) throw new Error(data.error)
  return data
}

const DAY_OPTIONS = [1, 3, 7, 14, 30]
const DEFAULT_DAYS = 1

// Map a normalised value 0–1 onto a traffic colour (dark blue → cyan → yellow → red)
function trafficColor(t) {
  // stops: 0=navy, 0.3=blue, 0.6=cyan, 0.8=yellow, 1=red
  const stops = [
    [0.0,  [  8,  40, 100]],
    [0.25, [ 30, 100, 220]],
    [0.50, [ 30, 200, 200]],
    [0.75, [230, 210,  30]],
    [1.0,  [220,  30,  30]],
  ]
  for (let i = 1; i < stops.length; i++) {
    const [t0, c0] = stops[i - 1]
    const [t1, c1] = stops[i]
    if (t <= t1) {
      const f = (t - t0) / (t1 - t0)
      const r = Math.round(c0[0] + f * (c1[0] - c0[0]))
      const g = Math.round(c0[1] + f * (c1[1] - c0[1]))
      const b = Math.round(c0[2] + f * (c1[2] - c0[2]))
      return `rgb(${r},${g},${b})`
    }
  }
  return 'rgb(220,30,30)'
}

export default function FlowMapPage() {
  const mapRef      = useRef(null)   // leaflet Map instance
  const mountRef    = useRef(null)   // DOM div

  const [days, setDays] = useUrlState('days', DEFAULT_DAYS, DAY_OPTIONS)
  const flow = useResource(`/api/coverage/flow?days=${days}`, { load: readFlow })
  const { data } = flow

  // ── Initialise Leaflet map (once) ─────────────────────────────────────
  useEffect(() => {
    if (mapRef.current) return   // already mounted

    const map = L.map(mountRef.current, {
      center:    [51.5, -0.1],  // default; will be recentred once data loads
      zoom:      8,
      zoomControl: true,
    })

    L.tileLayer(streetTiles.url, {
      ...streetTiles.options,
      maxZoom: 18,
    }).addTo(map)

    mapRef.current = map
    return () => {
      map.remove()
      mapRef.current = null
    }
  }, [])

  // ── Draw the cells of the chosen period ──────────────────────────────
  useEffect(() => {
    const map = mapRef.current
    if (!map || !data) return
    const { cells, max_count, grid_deg: g, receiver_lat, receiver_lon } = data

    // Centre map on receiver if it hasn't been panned yet
    let marker = null
    if (receiver_lat != null && receiver_lon != null) {
      if (!map._flowCentred) {
        map.setView([receiver_lat, receiver_lon], 8)
        map._flowCentred = true
      }
      marker = L.circleMarker([receiver_lat, receiver_lon], {
        radius: 6, color: '#388bfd', fillColor: '#388bfd',
        fillOpacity: 1, weight: 2,
      }).bindTooltip('Receiver').addTo(map)
    }

    // Use log scale so low-density corridors are still visible
    const logMax = Math.log1p(max_count)
    // Build cells as canvas-renderer rectangles for performance
    const renderer = L.canvas()
    const layer = L.layerGroup()
    for (const [lat, lon, count] of cells) {
      const t = Math.log1p(count) / logMax
      L.rectangle([[lat, lon], [lat + g, lon + g]], {
        renderer,
        stroke: false,
        fillColor:   trafficColor(t),
        fillOpacity: 0.15 + t * 0.65,   // 0.15–0.80
      }).addTo(layer)
    }
    layer.addTo(map)
    return () => {
      layer.remove()
      marker?.remove()
    }
  }, [data])

  return (
    <div className={styles.page}>
      <div className={styles.toolbar}>
        <h2 className={styles.title}>Traffic Flow</h2>

        <div className={styles.controls}>
          {DAY_OPTIONS.map(d => (
            <button
              key={d}
              className={days === d ? styles.btnActive : styles.btn}
              onClick={() => setDays(d)}
            >{d}d</button>
          ))}
        </div>

        <RequestState resource={flow} name="traffic" />
        {data && (
          <span className={styles.meta} role="status">
            {data.cells.length
              ? `${data.cells.length.toLocaleString()} cells · peak ${data.max_count.toLocaleString()} samples`
              : 'No positions recorded in this period.'}
          </span>
        )}
      </div>

      <div className={styles.mapWrap} ref={mountRef} />

      <div className={styles.legend}>
        <span className={styles.legendLabel}>Low</span>
        <div className={styles.gradBar} />
        <span className={styles.legendLabel}>High</span>
        <span className={styles.legendNote}>· 0.05° grid (~3 nm) · log scale · © OpenStreetMap contributors</span>
      </div>
    </div>
  )
}
