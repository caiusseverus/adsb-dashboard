// How far off places have been, from the 30-day record: by area, hour, height and radars giving range.
import { useEffect, useRef } from 'react'
import L from 'leaflet'
import 'leaflet/dist/leaflet.css'
import { darkTiles } from '../utils/mapTiles'
import { BASES, MEASURES, MIN_CHECKS, describeFigures, formatKnown, formatShare, legend, shareOf, stepColor } from '../utils/localise'
import { useHistoryData } from './useHistoryData'
import { RequestState } from './RequestState'
import styles from './LocaliseAccuracy.module.css'
import { NEUTRAL } from '../utils/theme'
import { useUrlState } from '../hooks/useUrlState'

const PERIODS = { day: ['Last 24 hours', 'hours=24'], week: ['Last 7 days', 'hours=168'], month: ['Last 30 days', 'hours=720'],
  change: ['Since the last change', 'hours=720&latest_version=true'] }
const HEIGHTS = { low: 'Under 10,000 ft', middle: '10,000 to 25,000 ft', high: 'Above 25,000 ft', unknown: 'Not sent' }
const SOURCES = { adsb: 'ADS-B', mlat: 'MLAT' }

function AccuracyMap({ receiver, cells, measure }) {
  const container = useRef(null)
  const layers = useRef(null)
  const framed = useRef(false)

  useEffect(() => {
    const map = L.map(container.current, { center: [receiver.lat, receiver.lon], zoom: 6 })
    L.tileLayer(darkTiles.url, darkTiles.options).addTo(map)
    layers.current = { map, squares: L.layerGroup().addTo(map) }
    L.circleMarker([receiver.lat, receiver.lon], { radius: 4, color: '#e6edf3', weight: 2, fillOpacity: 0 })
      .bindTooltip('Receiver').addTo(map)
    const resize = new ResizeObserver(() => map.invalidateSize())
    resize.observe(container.current)
    return () => {
      resize.disconnect()
      map.remove()
      framed.current = false
    }
  }, [receiver.lat, receiver.lon])

  useEffect(() => {
    const { map, squares } = layers.current
    squares.clearLayers()
    const bounds = cells.map(c => [[c.south, c.west], [c.north, c.east]])
    cells.forEach((cell, i) => {
      const color = stepColor(measure, cell)
      L.rectangle(bounds[i], color
        ? { stroke: false, fillColor: color, fillOpacity: 0.7 }
        : { color: NEUTRAL, weight: 1, opacity: 0.6, fillOpacity: 0 })
        .bindTooltip(describeFigures(cell), { sticky: true }).addTo(squares)
    })
    if (!framed.current && bounds.length) {
      framed.current = true
      map.fitBounds(L.latLngBounds(bounds.flat()), { padding: [10, 10], animate: false })
    }
  }, [cells, measure, receiver])

  return (
    <figure className={styles.figure}>
      <div ref={container} className={styles.map} role="region" aria-label={`Map of ${MEASURES[measure].label.toLowerCase()} by area`} />
      <figcaption>
        {MEASURES[measure].label} in squares of 50 km
        <ul>
          {legend(measure).map(step => <li key={step.label}><i style={{ background: step.color }} />{step.label}</li>)}
          <li><i className={styles.few} />under {MIN_CHECKS} checks</li>
        </ul>
      </figcaption>
    </figure>
  )
}

// total: the checks to take the share placed of, where the rows hold placed ones only.
function Figures({ caption, first, rows, extra, total }) {
  return (
    <table className={styles.figures}>
      <caption>{caption}</caption>
      <thead><tr>
        <th scope="col">{first}</th><th scope="col">Checks</th><th scope="col">Placed</th><th scope="col">Typical error</th>
        <th scope="col">At 90 %</th><th scope="col">Within expected</th>{extra && <th scope="col">{extra.label}</th>}
      </tr></thead>
      <tbody>
        {rows.map(row => (
          <tr key={row.name} className={row.tried < MIN_CHECKS ? styles.thin : undefined}>
            <th scope="row">{row.name}</th>
            <td>{row.tried.toLocaleString()}</td>
            <td>{formatShare(total ? row.placed / total : shareOf(row))}</td>
            <td>{formatKnown(row.median_km)}</td>
            <td>{formatKnown(row.p90_km)}</td>
            <td>{formatShare(row.compared ? row.within_expected / row.compared : null)}</td>
            {extra && <td>{extra.of(row)}</td>}
          </tr>
        ))}
      </tbody>
    </table>
  )
}

function Choice({ label, value, onChange, options }) {
  return (
    <label>{label}
      <select value={value} onChange={event => onChange(event.target.value)}>
        {Object.entries(options).map(([key, name]) => <option key={key} value={key}>{name}</option>)}
      </select>
    </label>
  )
}

export default function LocaliseAccuracy({ receiver }) {
  const [source, setSource] = useUrlState('source', 'adsb', Object.keys(SOURCES))
  const [period, setPeriod] = useUrlState('period', 'day', Object.keys(PERIODS))
  const [height, setHeight] = useUrlState('height', 'all', ['all', 'low', 'middle', 'high'])
  const [measure, setMeasure] = useUrlState('measure', 'error', ['error', 'placed'])
  const record = useHistoryData(
    `/api/localise/accuracy?source=${source}&${PERIODS[period][1]}${height === 'all' ? '' : `&height=${height}`}`, true)
  const { data: latest, loading, error } = record
  // The figures before stay while others load, so that the map is not drawn anew at every choice.
  const last = useRef(null)
  if (latest) last.current = latest
  const data = error && !latest ? null : last.current

  const unknown = new Map((data?.unknown ?? []).map(row => [row.hour, row]))
  const hours = (data?.hours ?? []).filter(row => row.tried || unknown.has(row.hour))
    .map(row => ({ ...row, name: `${String(row.hour).padStart(2, '0')}:00` }))
  return (
    <section aria-label="Accuracy record">
      <div className={styles.filters}>
        <Choice label="Compared with" value={source} onChange={setSource} options={SOURCES} />
        <Choice label="Period" value={period} onChange={setPeriod}
          options={Object.fromEntries(Object.entries(PERIODS).map(([key, [name]]) => [key, name]))} />
        <Choice label="Height" value={height} onChange={setHeight}
          options={{ all: 'All heights', low: HEIGHTS.low, middle: HEIGHTS.middle, high: HEIGHTS.high }} />
        <Choice label="Map shows" value={measure} onChange={setMeasure}
          options={{ error: MEASURES.error.label, placed: MEASURES.placed.label }} />
      </div>
      {(error || !data) && <RequestState resource={record} name="the accuracy record" />}
      {data && <div className={loading ? styles.loading : undefined} aria-busy={loading}>
        <p className={styles.total} role="status">
          {data.all.tried
            ? <><strong>{describeFigures(data.all)}.</strong> First check {new Date(data.first * 1000).toLocaleString()}.</>
            : `No checks against ${SOURCES[data.source]} for this choice yet. Checks are saved every minute while aircraft are being placed.`}
          {' '}{data.source === 'adsb'
            ? 'These aircraft send a position and are placed as if they did not. They also help keep the radars in step, so the figures flatter a little.'
            : 'These aircraft send no position. MLAT has an error of its own, which counts here as ours.'}
        </p>
        <div className={styles.work}>
          <AccuracyMap receiver={receiver} cells={data.cells} measure={measure} />
          <div className={styles.tables}>
            <Figures caption="By radars giving range" first="Radars" rows={data.ranges.map(row => ({ ...row, name: row.radars }))} />
            <Figures caption="By what the place rests on" first="Place" total={data.all.tried}
              rows={data.bases.map(row => ({ ...row, name: BASES[row.basis] }))} />
            <Figures caption="By height" first="Height"
              rows={data.heights.filter(row => row.tried).map(row => ({ ...row, name: HEIGHTS[row.height] }))} />
            <Figures caption="By hour, UTC. The last column is aircraft with neither ADS-B nor MLAT, whose error nobody knows."
              first="Hour" rows={hours}
              extra={{ label: 'Placed, neither', of: row => formatShare(unknown.has(row.hour) ? shareOf(unknown.get(row.hour)) : null) }} />
          </div>
        </div>
      </div>}
    </section>
  )
}
