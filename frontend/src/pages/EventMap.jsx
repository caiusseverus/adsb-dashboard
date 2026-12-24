import { useEffect, useRef } from 'react'
import L from 'leaflet'
import 'leaflet/dist/leaflet.css'
import { closeMap } from '../utils/closeMap'
import { darkTiles } from '../utils/mapTiles'
import { utcClock } from '../utils/events'
import styles from './EventsPage.module.css'

const coords = p => [p.lat, p.lon]

export default function EventMap({ aircraft, at }) {
  const container = useRef(null)
  const layers = useRef(null)
  useEffect(() => {
    const map = L.map(container.current, { scrollWheelZoom: false })
    L.tileLayer(darkTiles.url, darkTiles.options).addTo(map)
    layers.current = { map, paths: L.layerGroup().addTo(map), dots: L.layerGroup().addTo(map) }
    const resize = new ResizeObserver(() => map.invalidateSize())
    resize.observe(container.current)
    return () => {
      resize.disconnect()
      closeMap(map)
    }
  }, [])

  useEffect(() => {
    const { map, paths } = layers.current
    paths.clearLayers()
    const bounds = L.latLngBounds([])
    for (const { fixes, color } of aircraft) {
      const runs = []
      let previous
      for (const p of fixes) {
        if (!previous || p.ts - previous.ts > 15) runs.push([])
        runs.at(-1).push(coords(p))
        bounds.extend(coords(p))
        previous = p
      }
      for (const run of runs) {
        if (run.length === 1) L.circleMarker(run[0], { color, radius: 2 }).addTo(paths)
        else L.polyline(run, { color, weight: 3 }).addTo(paths)
      }
    }
    if (bounds.isValid()) map.fitBounds(bounds, { padding: [25, 25], maxZoom: 14, animate: false })
  }, [aircraft])

  useEffect(() => {
    const { dots } = layers.current
    dots.clearLayers()
    for (const { icao, fixes, color } of aircraft) {
      const fix = fixes.findLast(p => p.ts <= at && at - p.ts < 15)
      if (!fix) continue
      const label = document.createElement('span')
      label.textContent = icao + ' · ' + utcClock(fix.ts)
      L.circleMarker(coords(fix), { radius: 6, color: '#fff', weight: 2, fillColor: color, fillOpacity: 1 })
        .bindTooltip(label).addTo(dots)
    }
  }, [aircraft, at])

  return <div ref={container} className={styles.eventMap} role="region" aria-label="Event track map" />
}
