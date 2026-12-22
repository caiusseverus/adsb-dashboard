// Aircraft that send no ADS-B position, with or without MLAT, placed from their replies to radars. The answers stay on this page.
import { useEffect, useMemo, useRef, useState, useSyncExternalStore } from 'react'
import L from 'leaflet'
import 'leaflet/dist/leaflet.css'
import { createPollingStore } from '../hooks/pollingStore'
import { useRadarTracks } from '../hooks/useRadarTracks'
import { darkTiles } from '../utils/mapTiles'
import { codeName } from '../utils/codeName'
import { radarLabel } from '../utils/radarList'
import {
  GRADES, countGrades, describeMiss, describeReason, describeSources, describeState, describeWhy, errorEllipse,
  formatAge, formatError, headingDeg, radarEvidence, sortAircraft, speedKt,
} from '../utils/localise'
import styles from './LocalisePage.module.css'

const API_BASE = import.meta.env.PROD ? '' : 'http://localhost:8000'
const POLL_MS = 5000
const COLOR = { good: '#3fb950', rough: '#d29922', path: '#93dfed', bearing: '#bc8cff', off: '#6e7681' }

const store = createPollingStore('/api/localise', POLL_MS, data => data, { status: null, aircraft: null })
const idle = { subscribe: () => () => {}, current: () => null }

function useDetail(icao) {
  const detail = useMemo(() => icao
    ? createPollingStore(`/api/localise/aircraft/${icao}`, POLL_MS, data => ({ data }), { data: null })
    : idle, [icao])
  return useSyncExternalStore(detail.subscribe, detail.current)
}

// Shape carries the grade as well as colour: filled for good, open for rough.
function markerIcon(place, grade, selected, old) {
  const color = COLOR[grade]
  const turn = speedKt(place) > 40 ? headingDeg(place) : null
  const shape = turn == null
    ? '<circle r="5"/>'
    : `<path transform="rotate(${Math.round(turn)})" d="M0,-9 L6,7 L0,3.5 L-6,7 Z"/>`
  return L.divIcon({
    className: '', iconSize: [28, 28], iconAnchor: [14, 14],
    html: `<svg viewBox="-14 -14 28 28" width="28" height="28" opacity="${old ? 0.45 : 1}">
      ${selected ? '<circle r="12.5" fill="none" stroke="#e6edf3" stroke-width="1.5"/>' : ''}
      <g fill="${grade === 'good' ? color : '#0d131a'}" stroke="${grade === 'good' ? '#0b0c10' : color}"
        stroke-width="${grade === 'good' ? 1 : 2}" stroke-linejoin="round">${shape}</g></svg>`,
  })
}

const name = row => row.callsign || row.icao

function LocaliseMap({ receiver, rows, selected, detail, radarName, onSelect, now }) {
  const container = useRef(null)
  const layers = useRef(null)
  const framed = useRef(false)

  useEffect(() => {
    const map = L.map(container.current, { center: [receiver.lat, receiver.lon], zoom: 7 })
    L.tileLayer(darkTiles.url, darkTiles.options).addTo(map)
    L.circleMarker([receiver.lat, receiver.lon], { radius: 5, color: '#388bfd', weight: 2, fillOpacity: 0.3 })
      .bindTooltip('Receiver').addTo(map)
    layers.current = { map, evidence: L.layerGroup().addTo(map), aircraft: L.layerGroup().addTo(map) }
    const resize = new ResizeObserver(() => map.invalidateSize())
    resize.observe(container.current)
    return () => {
      resize.disconnect()
      map.remove()
      framed.current = false
    }
  }, [receiver.lat, receiver.lon])

  useEffect(() => {
    const { map, aircraft } = layers.current
    aircraft.clearLayers()
    const placed = rows.filter(row => row.place)
    for (const row of placed) {
      const { place } = row
      const chosen = row.icao === selected
      const at = [place.lat, place.lon]
      if (row.trail.length > 1) {
        L.polyline(row.trail.map(p => [p.lat, p.lon]), {
          color: COLOR[place.grade], weight: chosen ? 2 : 1, opacity: chosen ? 0.9 : 0.4, interactive: false,
        }).addTo(aircraft)
      }
      L.polygon(errorEllipse(place), {
        color: COLOR[place.grade], weight: 1, opacity: chosen ? 0.9 : 0.35, fillOpacity: chosen ? 0.12 : 0.04, interactive: false,
      }).addTo(aircraft)
      const label = document.createElement('span')
      label.textContent = `${name(row)}, ${formatError(place.error_km)}`
      L.marker(at, {
        icon: markerIcon(place, place.grade, chosen, now - place.ts > 30), title: name(row), alt: name(row),
        zIndexOffset: chosen ? 500 : 0,
      }).bindTooltip(label, { direction: 'right', offset: [10, 0] }).on('click', () => onSelect(row.icao)).addTo(aircraft)
    }
    if (!framed.current && placed.length) {
      framed.current = true
      map.fitBounds(L.latLngBounds([[receiver.lat, receiver.lon], ...placed.map(r => [r.place.lat, r.place.lon])]),
        { padding: [40, 40], maxZoom: 9, animate: false })
    }
  }, [rows, selected, receiver, onSelect, now])

  useEffect(() => {
    const { evidence } = layers.current
    evidence.clearLayers()
    if (!detail) return
    for (const item of detail.evidence) {
      if (!item.line) continue
      const agrees = item.agrees !== false
      L.polyline(item.line, {
        color: agrees ? COLOR[item.kind] : COLOR.off, weight: 1.5, opacity: agrees ? 0.8 : 0.6,
        dashArray: agrees ? null : '3 6', interactive: false,
      }).addTo(evidence)
    }
    for (const radar of detail.radars) {
      const label = document.createElement('span')
      label.textContent = radarName(radar)
      L.circleMarker([radar.lat, radar.lon], { radius: 4, color: '#e6edf3', weight: 1.5, fillColor: '#0d131a', fillOpacity: 1 })
        .bindTooltip(label, { permanent: true, direction: 'top', className: styles.radarLabel }).addTo(evidence)
    }
  }, [detail, radarName])

  // Bring a newly chosen aircraft into view, once.
  const place = rows.find(row => row.icao === selected)?.place
  const target = useRef(null)
  target.current = place
  useEffect(() => {
    const { map } = layers.current
    if (target.current && !map.getBounds().pad(-0.1).contains([target.current.lat, target.current.lon])) {
      map.panTo([target.current.lat, target.current.lon])
    }
  }, [selected])

  return <div ref={container} className={styles.map} role="region" aria-label="Map of placed aircraft" />
}

function SelfCheck({ check }) {
  const grade = key => {
    const row = check[key]
    return (
      <div className={styles.checkGrade}>
        <dt>{GRADES[key].label}</dt>
        <dd>{row.n
          ? <><strong>{formatError(row.median_km)}</strong> typical, {formatError(row.p90_km)} at 90 %, from {row.n}</>
          : 'none yet'}</dd>
      </div>
    )
  }
  return (
    <section className={styles.check} aria-label="Self-check">
      <p>
        <strong>Self-check, last hour.</strong> Aircraft that do send a position are placed as if they did not, and
        compared. {check.tried
          ? `${check.all.n} of ${check.tried} tries gave a place.`
          : 'No tries yet.'}
      </p>
      <dl>{grade('good')}{grade('rough')}</dl>
    </section>
  )
}

function Detail({ row, detail, radarName, onOpen, onClose, now }) {
  const { place } = row
  const current = row.grade in { good: 1, rough: 1 }
  const evidence = detail ? radarEvidence(detail, radarName) : []
  return (
    <section className={styles.detail} aria-label={`Evidence for ${name(row)}`}>
      <header>
        <h2>{name(row)}</h2>
        <button type="button" onClick={() => onOpen(row.icao)}>Aircraft details</button>
        <button type="button" onClick={onClose}>Close</button>
      </header>
      <dl className={styles.facts}>
        <div><dt>Address</dt><dd>{row.icao}</dd></div>
        <div><dt>Why it is here</dt><dd>{describeWhy(row.why)}</dd></div>
        <div>
          <dt>Place</dt>
          <dd>{place ? `${place.lat.toFixed(3)}, ${place.lon.toFixed(3)}, ${formatAge(now - place.ts)} ago` : 'None yet'}</dd>
        </div>
        <div><dt>Expected error</dt><dd>{place ? formatError(place.error_km) : '—'}</dd></div>
        <div>
          <dt>Altitude</dt>
          <dd>{row.altitude_ft != null
            ? `${row.altitude_ft.toLocaleString()} ft${row.maybe_ground ? ', possibly on the ground' : ''}`
            : row.height_km != null ? `Not sent, about ${Math.round(row.height_km / 0.3048) * 1000} ft worked out` : 'Not sent'}</dd>
        </div>
        <div><dt>Motion</dt><dd>{place ? `${Math.round(speedKt(place))} kt towards ${Math.round(headingDeg(place))}°` : '—'}</dd></div>
      </dl>
      {!current && <p className={styles.reason}>{describeReason(row.reason)}{place ? '. The place shown is the last one found.' : '.'}</p>}
      <table className={styles.evidence}>
        <caption>
          What each radar said in the last half minute, and how far that is from {current ? 'the place' : 'the best attempt'}
        </caption>
        <thead><tr>
          <th scope="col">Radar</th>
          <th scope="col">Passes</th>
          <th scope="col"><i style={{ background: COLOR.bearing }} />Bearing</th>
          <th scope="col"><i style={{ background: COLOR.path }} />Range</th>
        </tr></thead>
        <tbody>
          {evidence.map(item => (
            <tr key={item.radar.id}>
              <th scope="row">{item.name}</th>
              <td>{item.passes}</td>
              {[['bearing', 'deg'], ['path', 'km']].map(([kind, unit]) => (
                <td key={kind} className={item[kind]?.agrees === false ? styles.off : undefined}>
                  {describeMiss(item[kind], unit)}{item[kind]?.agrees === false ? ', left out' : ''}
                </td>
              ))}
            </tr>
          ))}
          {!evidence.length && <tr><td colSpan={4}>{detail ? 'No reply matched to a radar in the last half minute' : 'Loading…'}</td></tr>}
        </tbody>
      </table>
    </section>
  )
}

export default function LocalisePage({ onSelectIcao }) {
  const { status, aircraft, failed, loadedAt } = useSyncExternalStore(store.subscribe, store.current)
  const { radars } = useRadarTracks()
  const [selected, setSelected] = useState(null)
  const [busy, setBusy] = useState(false)
  const [modeFailed, setModeFailed] = useState(false)
  const detail = useDetail(selected)?.data ?? null

  const radarName = useMemo(() => {
    const known = new Map((radars ?? []).map(radar => [radar.id, radarLabel(radar)]))
    return radar => known.get(radar.id) ?? codeName(radar.code)
  }, [radars])
  const rows = useMemo(() => sortAircraft(aircraft ?? []), [aircraft])
  const row = rows.find(r => r.icao === selected)
  const now = (loadedAt ?? 0) / 1000

  async function setMode(enabled) {
    setBusy(true)
    try {
      const response = await fetch(`${API_BASE}/api/localise/mode`, {
        method: 'PUT', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ enabled }),
      })
      setModeFailed(!response.ok)
      await store.reload()
    } catch {
      setModeFailed(true)
    } finally {
      setBusy(false)
    }
  }

  if (!status) {
    return <main className={styles.main}><p className={styles.notice} role="status">
      {failed ? 'Could not read the aircraft location service. Trying again every 5 seconds.' : 'Loading…'}
    </p></main>
  }
  const notice = describeState(status)
  if (status.state === 'unavailable') {
    return <main className={styles.main}><p className={styles.notice}>{notice}</p></main>
  }
  const counts = countGrades(rows)
  return (
    <main className={styles.main}>
      <div className={styles.bar}>
        <p>
          <strong>{counts.placed} placed</strong> of {rows.length} aircraft without ADS-B, using {status.radars} radars
          {status.cycle.skipped > 0 && `. ${status.cycle.skipped} waiting their turn`}
        </p>
        <button type="button" disabled={busy} onClick={() => setMode(!status.enabled)}>
          {status.enabled ? 'Pause' : 'Resume'}
        </button>
      </div>
      {(notice || failed || modeFailed) && <p className={styles.notice} role="status">
        {failed ? `No update since ${new Date(loadedAt).toLocaleTimeString()}. Trying again every 5 seconds.`
          : modeFailed ? 'The change was not accepted. Try again.' : notice}
      </p>}
      <div className={styles.work}>
        <div className={styles.list}>
          <table>
            <thead><tr>
              <th scope="col">Aircraft</th><th scope="col">Place</th><th scope="col">Expected error</th><th scope="col">Altitude</th>
            </tr></thead>
            <tbody>
              {rows.map(r => {
                const placed = r.grade === 'good' || r.grade === 'rough'
                return (
                  <tr key={r.icao} className={r.icao === selected ? styles.selected : undefined}>
                    <th scope="row">
                      <button type="button" aria-pressed={r.icao === selected}
                        onClick={() => setSelected(r.icao === selected ? null : r.icao)}>{name(r)}</button>
                      <small>{[r.type_code, r.military && 'military', r.heard_s > 15 && `heard ${formatAge(r.heard_s)} ago`].filter(Boolean).join(', ')}</small>
                    </th>
                    <td title={GRADES[r.grade].meaning}>
                      <span className={placed ? styles[r.grade] : styles.unplaced}>{GRADES[r.grade].label}</span>
                      <small>{placed ? describeSources(r) : describeReason(r.reason)}</small>
                    </td>
                    <td>{placed ? formatError(r.place.error_km) : '—'}</td>
                    <td>{r.altitude_ft != null ? `${r.altitude_ft.toLocaleString()} ft` : '—'}</td>
                  </tr>
                )
              })}
              {!rows.length && <tr><td colSpan={4} className={styles.empty}>
                Every aircraft heard now sends ADS-B.
              </td></tr>}
            </tbody>
          </table>
        </div>
        <div className={styles.side}>
          <LocaliseMap receiver={status.receiver} rows={rows} selected={selected} detail={row ? detail : null}
            radarName={radarName} onSelect={setSelected} now={now} />
          {row
            ? <Detail row={row} detail={detail} radarName={radarName} onOpen={onSelectIcao} onClose={() => setSelected(null)} now={now} />
            : <p className={styles.hint}>Choose an aircraft to see the bearings and ranges behind its place.</p>}
        </div>
      </div>
      <SelfCheck check={status.self_check} />
    </main>
  )
}
