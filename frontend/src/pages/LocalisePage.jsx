// Aircraft that send no ADS-B position, with or without MLAT, placed from their replies to radars. The answers stay on this page.
import { forwardRef, useEffect, useMemo, useRef, useSyncExternalStore } from 'react'
import L from 'leaflet'
import 'leaflet/dist/leaflet.css'
import { closeMap } from '../utils/closeMap'
import LocaliseAccuracy from '../components/LocaliseAccuracy'
import { createPollingStore } from '../hooks/pollingStore'
import { useRadarTracks } from '../hooks/useRadarTracks'
import { darkTiles } from '../utils/mapTiles'
import { codeName } from '../utils/codeName'
import { fmtClock } from '../utils/format'
import { radarLabel } from '../utils/radarList'
import {
  GRADES, countGrades, describeMiss, describeReason, describeSource, describeSources, describeState, describeWhy, errorEllipse,
  formatAge, formatError, formatKnown,
  headingDeg, lastCompared, radarEvidence, sortAircraft, speedKt, splitTrail,
} from '../utils/localise'
import styles from './LocalisePage.module.css'
import { useUrlState } from '../hooks/useUrlState'
import { icaoAddress } from '../utils/address'

const POLL_MS = 5000
const COLOR = { good: '#3fb950', rough: '#d29922', path: '#93dfed', bearing: '#bc8cff', off: '#6e7681', known: '#e6edf3' }
const CHECKS_SHOWN = 10

const store = createPollingStore('/api/localise', POLL_MS, data => data, { status: null, aircraft: null, checks: null })
const idle = { subscribe: () => () => {}, current: () => null }

function useDetail(icao) {
  const detail = useMemo(() => icao
    ? createPollingStore(`/api/localise/aircraft/${icao}`, POLL_MS, data => ({ data }), { data: null })
    : idle, [icao])
  return useSyncExternalStore(detail.subscribe, detail.current)
}

// Shape carries the grade as well as colour: filled for good, open for rough, broken for one only carried on.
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
        stroke-width="${grade === 'good' ? 1 : 2}" ${place.basis === 'carried' ? 'stroke-dasharray="3 2.5"' : ''} stroke-linejoin="round">${shape}</g></svg>`,
  })
}

// Where ADS-B or MLAT had the aircraft: a square, so it cannot be taken for a place worked out here.
const KNOWN_ICON = L.divIcon({
  className: '', iconSize: [16, 16], iconAnchor: [8, 8],
  html: `<svg viewBox="-8 -8 16 16" width="16" height="16"><rect x="-4.5" y="-4.5" width="9" height="9"
    fill="#0d131a" stroke="${COLOR.known}" stroke-width="2"/></svg>`,
})

const name = row => row.callsign || row.icao

function LocaliseMap({ receiver, rows, selected, detail, radarName, onSelect, now }) {
  const container = useRef(null)
  const layers = useRef(null)
  const markers = useRef(new Map())   // kept between reads, so an open label stays open
  const framed = useRef(false)

  useEffect(() => {
    const map = L.map(container.current, { center: [receiver.lat, receiver.lon], zoom: 7 })
    L.tileLayer(darkTiles.url, darkTiles.options).addTo(map)
    L.circleMarker([receiver.lat, receiver.lon], { radius: 5, color: '#388bfd', weight: 2, fillOpacity: 0.3 })
      .bindTooltip('Receiver').addTo(map)
    layers.current = { map, evidence: L.layerGroup().addTo(map), aircraft: L.layerGroup().addTo(map) }
    const placed = markers.current
    const resize = new ResizeObserver(() => map.invalidateSize())
    resize.observe(container.current)
    return () => {
      resize.disconnect()
      closeMap(map)
      placed.clear()
      framed.current = false
    }
  }, [receiver.lat, receiver.lon])

  useEffect(() => {
    const { map, aircraft } = layers.current
    aircraft.clearLayers()
    const gone = new Set(markers.current.keys())
    const mark = (key, at, icon, label, options, onClick) => {
      gone.delete(key)
      let marker = markers.current.get(key)
      if (!marker) {
        marker = L.marker(at, { icon, ...options }).bindTooltip('', { direction: 'right', offset: [10, 0] }).addTo(map)
        markers.current.set(key, marker)
      }
      marker.setLatLng(at).setZIndexOffset(options.zIndexOffset)
      if (marker.options.icon.options.html !== icon.options.html) marker.setIcon(icon)
      marker.setTooltipContent(label).off('click')
      if (onClick) marker.on('click', onClick)
    }
    const placed = rows.filter(row => row.place)
    for (const row of placed) {
      const { place } = row
      const chosen = row.icao === selected
      const at = [place.lat, place.lon]
      for (const { carried, points } of splitTrail(row.trail)) {
        L.polyline(points.map(p => [p.lat, p.lon]), {
          color: COLOR[place.grade], weight: chosen ? 2 : 1, opacity: (chosen ? 0.9 : 0.4) * (carried ? 0.6 : 1),
          dashArray: carried ? '3 5' : null, interactive: false,
        }).addTo(aircraft)
      }
      L.polygon(errorEllipse(place), {
        dashArray: place.basis === 'carried' ? '3 5' : null,
        color: COLOR[place.grade], weight: 1, opacity: chosen ? 0.9 : 0.35, fillOpacity: chosen ? 0.12 : 0.04, interactive: false,
      }).addTo(aircraft)
      const compared = chosen ? lastCompared(row) : null
      if (compared) {
        const { known } = compared
        const track = row.trail.filter(p => p.known).map(p => [p.known.lat, p.known.lon])
        if (track.length > 1) {
          L.polyline(track, { color: COLOR.known, weight: 1, opacity: 0.6, interactive: false }).addTo(aircraft)
        }
        L.polyline([[compared.lat, compared.lon], [known.lat, known.lon]], {
          color: COLOR.known, weight: 1.5, dashArray: '2 4', interactive: false,
        }).addTo(aircraft)
        mark('known', [known.lat, known.lon], KNOWN_ICON,
          `${describeSource(known)} position, ${formatKnown(known.off_km)} from estimate`,
          { zIndexOffset: 400, keyboard: false, alt: '' })
      }
      const label = document.createElement('span')
      label.textContent = `${name(row)}, ±${formatError(place.error_km)}`
      mark(row.icao, at, markerIcon(place, place.grade, chosen, now - place.ts > 30), label,
        { alt: name(row), zIndexOffset: chosen ? 500 : 0 }, () => onSelect(row.icao))
    }
    for (const key of gone) {
      markers.current.get(key).remove()
      markers.current.delete(key)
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

  return <div ref={container} className={styles.map} role="region" aria-label="Map of located aircraft" />
}

function MeasuredErrors({ label, check, children }) {
  const grade = key => {
    const row = check[key]
    return (
      <div className={styles.checkGrade}>
        <dt>{GRADES[key].label}</dt>
        <dd>{row.n
          ? <>Median <strong>{formatKnown(row.median_km)}</strong>, 90% within {formatKnown(row.p90_km)} ({row.n.toLocaleString()} checks)</>
          : '—'}</dd>
      </div>
    )
  }
  return (
    <section className={styles.check} aria-label={label}>
      <p><strong>{label}, last hour:</strong> {children}</p>
      <dl>{grade('good')}{grade('rough')}</dl>
    </section>
  )
}

const Detail = forwardRef(function Detail({ row, detail, failed, radarName, onOpen, onClose, now }, ref) {
  const { place } = row
  const current = row.grade in { good: 1, rough: 1 }
  const compared = lastCompared(row)
  const evidence = detail ? radarEvidence(detail, radarName) : []
  return (
    <section ref={ref} className={styles.detail} aria-label={`Details for ${name(row)}`}>
      <header>
        <h2>{name(row)}</h2>
        <button type="button" onClick={() => onOpen(row.icao)}>Aircraft details</button>
        <button type="button" onClick={onClose}>Close</button>
      </header>
      {failed && detail && <p className={styles.notice} role="status">Not updating. Retrying.</p>}
      <dl className={styles.facts}>
        <div><dt>ICAO</dt><dd>{row.icao}</dd></div>
        <div><dt>ADS-B status</dt><dd>{describeWhy(row.why)}</dd></div>
        <div>
          <dt>Position</dt>
          <dd>{place ? `${place.lat.toFixed(3)}, ${place.lon.toFixed(3)}, ${formatAge(now - place.ts)} ago` : '—'}</dd>
        </div>
        <div><dt>Estimated error</dt><dd>{place ? formatError(place.error_km) : '—'}</dd></div>
        <div>
          <dt>Measured error</dt>
          <dd>{compared
            ? `${formatKnown(compared.known.off_km)} from ${describeSource(compared.known)}, ${formatAge(now - compared.ts)} ago`
            : place && row.why === 'mlat' ? 'Waiting for MLAT' : '—'}</dd>
        </div>
        <div>
          <dt>Altitude</dt>
          <dd>{row.altitude_ft != null
            ? `${row.altitude_ft.toLocaleString()} ft${row.maybe_ground ? ', may be on the ground' : ''}`
            : row.height_km != null ? `About ${(Math.round(row.height_km / 0.3048) * 1000).toLocaleString()} ft (estimated)` : '—'}</dd>
        </div>
        <div><dt>Motion</dt><dd>{place ? `${Math.round(speedKt(place))} kt towards ${Math.round(headingDeg(place))}°` : '—'}</dd></div>
      </dl>
      {current && place.basis === 'carried' && <p className={styles.reason}>
        Projected from its last course for {formatAge(place.carried_s)}.
      </p>}
      {current && place.basis === 'clusters' && <p className={styles.reason}>
        Located by when it answers as each radar’s beam passes. Usually 1 to 3 nm off; about one in fifty is far off.
      </p>}
      {current && place.basis === 'combined' && <p className={styles.reason}>
        Located from several weak measurements taken together.
      </p>}
      {!current && <p className={styles.reason}>{describeReason(row.reason)}{place ? '. Last known position shown.' : '.'}</p>}
      <table className={styles.evidence}>
        <caption>
          Radars used in the last 30 s, with difference from the position
        </caption>
        <thead><tr>
          <th scope="col">Radar</th>
          <th scope="col">Sweeps</th>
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
                  {describeMiss(item[kind], unit)}{item[kind]?.agrees === false ? ', not used' : ''}
                </td>
              ))}
            </tr>
          ))}
          {!evidence.length && <tr><td colSpan={4}>{detail ? 'No radar replies in the last 30 s'
            : failed ? 'Could not load the radars used. Retrying.' : 'Loading…'}</td></tr>}
        </tbody>
      </table>
    </section>
  )
})

function Row({ row, selected, onSelect }) {
  const placed = row.grade === 'good' || row.grade === 'rough'
  const compared = placed ? lastCompared(row) : null
  const about = [row.type_code, row.military && 'military',
    row.why === 'check' ? `checked ${formatAge(row.solved_s)} ago` : row.heard_s > 15 && `heard ${formatAge(row.heard_s)} ago`]
  return (
    <tr className={selected ? styles.selected : undefined}>
      <th scope="row">
        <button type="button" aria-pressed={selected} onClick={() => onSelect(selected ? null : row.icao)}>{name(row)}</button>
        <small>{about.filter(Boolean).join(', ')}</small>
      </th>
      <td>
        <span className={placed ? styles[row.grade] : styles.unplaced}>{GRADES[row.grade].label}</span>
        <small>{placed ? describeSources(row) : describeReason(row.reason)}</small>
      </td>
      <td>{placed ? formatError(row.place.error_km) : '—'}</td>
      <td>{compared ? <>{formatKnown(compared.known.off_km)}<small>from {describeSource(compared.known)}</small></> : '—'}</td>
      <td>{row.altitude_ft != null ? `${row.altitude_ft.toLocaleString()} ft` : '—'}</td>
    </tr>
  )
}

export default function LocalisePage({ onSelectIcao }) {
  const { status, aircraft, checks, failed, loadedAt } = useSyncExternalStore(store.subscribe, store.current)
  const { radars } = useRadarTracks()
  const [selected, setSelected] = useUrlState('aircraft', null, icaoAddress)
  const [view, setView] = useUrlState('view', 'live', ['live', 'accuracy'])
  const details = useRef(null)
  const read = useDetail(selected)
  const detail = read?.data ?? null

  const radarName = useMemo(() => {
    const known = new Map((radars ?? []).map(radar => [radar.id, radarLabel(radar)]))
    return radar => known.get(radar.id) ?? codeName(radar.code)
  }, [radars])
  const rows = useMemo(() => sortAircraft(aircraft ?? []), [aircraft])
  const listed = rows.find(r => r.icao === selected)
  // A check leaves the list after two minutes; what was read of it stays until it is closed.
  const row = listed ?? checks?.find(r => r.icao === selected)
    ?? (detail?.icao === selected && detail.why === 'check' ? detail : undefined)
  const onMap = useMemo(() => row && !listed ? [...rows, row] : rows, [rows, row, listed])
  const now = (loadedAt ?? 0) / 1000

  if (!status) {
    return <main className={styles.main}><p className={styles.notice} role="status">
      {failed ? 'Cannot reach the dashboard server. Retrying.' : 'Loading…'}
    </p></main>
  }
  const notice = describeState(status)
  if (status.state === 'unavailable') {
    return <main className={styles.main}><p className={styles.notice}>{notice}</p></main>
  }
  const counts = countGrades(rows)
  // The details open below the list on a narrow screen, out of sight.
  const choose = icao => {
    setSelected(icao)
    if (icao && window.matchMedia('(max-width: 1000px)').matches) {
      requestAnimationFrame(() => details.current?.scrollIntoView({ block: 'nearest', behavior: 'smooth' }))
    }
  }
  return (
    <main className={styles.main}>
      <div className={styles.bar}>
        <p>
          <strong>{counts.placed} of {rows.length}</strong> aircraft without ADS-B located, using {status.radars} radars
          {status.pulse_sequences?.in_step > 0 && `, ${status.pulse_sequences.in_step} with a known pulse pattern`}
        </p>
        <div className={styles.views} role="group" aria-label="View">
          {[['live', 'Live'], ['accuracy', 'Accuracy']].map(([key, label]) =>
            <button key={key} type="button" aria-pressed={view === key} onClick={() => setView(key)}>{label}</button>)}
        </div>
      </div>
      {(notice || failed) && <p className={styles.notice} role="status">
        {failed ? `Not updated since ${fmtClock(loadedAt / 1000)}. Retrying.` : notice}
      </p>}
      {view === 'accuracy' ? <LocaliseAccuracy receiver={status.receiver} /> : <>
      <div className={styles.work}>
        <div className={styles.list}>
          <table>
            <thead><tr>
              <th scope="col">Aircraft</th><th scope="col">Position</th><th scope="col">Estimated error</th>
              <th scope="col">Measured error</th><th scope="col">Altitude</th>
            </tr></thead>
            <tbody>
              {rows.map(r => <Row key={r.icao} row={r} selected={r.icao === selected} onSelect={choose} />)}
              {!rows.length && !notice && !failed && <tr><td colSpan={5} className={styles.empty}>
                No aircraft without ADS-B
              </td></tr>}
            </tbody>
            {checks?.length > 0 && <tbody>
              <tr><th scope="rowgroup" colSpan={5} className={styles.group}>
                Accuracy checks
              </th></tr>
              {checks.slice(0, CHECKS_SHOWN).map(r =>
                <Row key={r.icao} row={r} selected={r.icao === selected} onSelect={choose} />)}
            </tbody>}
          </table>
        </div>
        <div className={styles.side}>
          <LocaliseMap receiver={status.receiver} rows={onMap} selected={selected} detail={row ? detail : null}
            radarName={radarName} onSelect={setSelected} now={now} />
          {row
            ? <Detail ref={details} row={row} detail={detail} failed={read?.failed} radarName={radarName} onOpen={onSelectIcao} onClose={() => setSelected(null)} now={now} />
            : null}
        </div>
      </div>
      <MeasuredErrors label="Accuracy against ADS-B" check={status.self_check}>
        {status.self_check.tried ? `${status.self_check.all.n.toLocaleString()} of ${status.self_check.tried.toLocaleString()} located` : 'No checks yet'}
      </MeasuredErrors>
      <MeasuredErrors label="Difference from MLAT" check={status.mlat_check}>
        {status.mlat_check.all.n ? `${status.mlat_check.aircraft} aircraft` : 'No checks yet'}
      </MeasuredErrors>
      </>}
    </main>
  )
}
