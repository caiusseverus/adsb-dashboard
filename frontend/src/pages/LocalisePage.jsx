// Aircraft that send no ADS-B position, with or without MLAT, placed from their replies to radars. The answers stay on this page.
import { useEffect, useMemo, useRef, useState, useSyncExternalStore } from 'react'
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
  GRADES, countGrades, describeAltitude, describeMeasured, describeMiss, describeSource, describeSources, describeState, describeUnplaced, describeWait, describeWhy,
  errorEllipse, formatAge, formatError, formatKnown, headingDeg, isIdle, isPlaced, isSender, labelSides, lastCompared, measuredAge, radarEvidence, sortAircraft, speedKt, splitTrail,
} from '../utils/localise'
import styles from './LocalisePage.module.css'
import { useUrlState } from '../hooks/useUrlState'
import { icaoAddress } from '../utils/address'
import { BG, INSET, SELECT, TEXT } from '../utils/theme'

const POLL_MS = 5000
const COLOR = { good: '#3fb950', rough: '#d29922', path: '#93dfed', bearing: '#bc8cff', off: '#6e7681', known: TEXT }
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
    : `<path transform="rotate(${Math.round(turn)})" d="${ARROW}"/>`
  return L.divIcon({
    className: '', iconSize: [28, 28], iconAnchor: [14, 14],
    html: `<svg viewBox="-14 -14 28 28" width="28" height="28" opacity="${old ? 0.45 : 1}">
      ${selected ? `<circle r="12.5" fill="none" stroke="${SELECT}" stroke-width="2"/>` : ''}
      <g fill="${grade === 'good' ? color : INSET}" stroke="${grade === 'good' ? BG : color}"
        stroke-width="${grade === 'good' ? 1 : 2}" ${place.basis === 'carried' ? 'stroke-dasharray="5 1.8"' : ''} stroke-linejoin="round">${shape}</g></svg>`,
  })
}

// Where ADS-B or MLAT had the aircraft: a square, so it cannot be taken for a place worked out here.
const KNOWN_ICON = L.divIcon({
  className: '', iconSize: [16, 16], iconAnchor: [8, 8],
  html: `<svg viewBox="-8 -8 16 16" width="16" height="16"><rect x="-4.5" y="-4.5" width="9" height="9"
    fill="${INSET}" stroke="${COLOR.known}" stroke-width="2"/></svg>`,
})

const name = row => row.callsign || row.icao
const LABEL_PX = 6.6  // about the width of a letter on the map
const ARROW = 'M0,-9 L6,7 L0,3.5 L-6,7 Z'

function Legend() {
  const arrow = (color, open, dashed) => <path d={ARROW} transform="rotate(45)" fill={open ? INSET : color} stroke={color}
    strokeWidth={open ? 2 : 0} strokeDasharray={dashed ? '5 1.8' : undefined} />
  const entries = [
    ['Good', arrow(COLOR.good)],
    ['Rough', arrow(COLOR.rough, true)],
    ['Projected', arrow(COLOR.rough, true, true)],
    ['ADS-B or MLAT position', <rect x="-4.5" y="-4.5" width="9" height="9" fill={INSET} stroke={COLOR.known} strokeWidth="2" />],
  ]
  return <ul className={styles.legend} aria-label="Map symbols">
    {entries.map(([label, shape]) => <li key={label}>
      <svg viewBox="-12 -12 24 24" width="20" height="20" aria-hidden="true">{shape}</svg>{label}
    </li>)}
  </ul>
}

function LocaliseMap({ receiver, rows, selected, detail, radarName, onSelect, now }) {
  const container = useRef(null)
  const layers = useRef(null)
  const markers = useRef(new Map())   // kept between reads, so an open label stays open
  const framed = useRef(false)
  const [names, setNames] = useUrlState('names', 'on', ['on', 'off'])
  const [trails, setTrails] = useUrlState('trails', 'on', ['on', 'off'])
  const [radars, setRadars] = useUrlState('radars', 'off', ['on', 'off'])
  const [follow, setFollow] = useState(false)
  const [moved, setMoved] = useState(0)  // labels are placed anew when the map has moved
  const place = rows.find(row => row.icao === selected)?.place
  const following = follow && !!place

  useEffect(() => {
    const map = L.map(container.current, { center: [receiver.lat, receiver.lon], zoom: 7 })
    L.tileLayer(darkTiles.url, darkTiles.options).addTo(map)
    L.circleMarker([receiver.lat, receiver.lon], { radius: 5, color: '#388bfd', weight: 2, fillOpacity: 0.3 })
      .bindTooltip('Receiver').addTo(map)
    layers.current = { map, evidence: L.layerGroup().addTo(map), aircraft: L.layerGroup().addTo(map) }
    map.on('moveend', () => setMoved(count => count + 1))
    map.on('dragstart', () => setFollow(false))
    map.on('keydown', event => { if (event.originalEvent.key.startsWith('Arrow')) setFollow(false) })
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
    const mark = (key, at, icon, label, side, options, onClick) => {
      gone.delete(key)
      let marker = markers.current.get(key)
      if (!marker) {
        marker = L.marker(at, { icon, ...options }).addTo(map)
        markers.current.set(key, marker)
      }
      // side: where the label stays, or null for one that shows only under the pointer.
      if (marker.side !== side) {
        const direction = side ?? 'right'
        const offset = { right: [10, 0], left: [-10, 0], top: [0, -10], bottom: [0, 10] }[direction]
        marker.unbindTooltip().bindTooltip('', { direction, offset, permanent: !!side, className: side ? styles.mapLabel : '' })
        marker.side = side
      }
      marker.setLatLng(at).setZIndexOffset(options.zIndexOffset)
      if (marker.options.icon.options.html !== icon.options.html) marker.setIcon(icon)
      marker.setTooltipContent(label).off('click')
      if (onClick) marker.on('click', onClick)
    }
    const placed = rows.filter(row => row.place)
    // A place shown after the aircraft was lost says how old it is.
    const labels = placed.map(row => [name(row), describeAltitude(row, now)?.text, !isPlaced(row) && `${formatAge(measuredAge(row.place, now))} ago`].filter(Boolean).join(', '))
    const order = placed.map((_, i) => i).sort((a, b) => (placed[b].icao === selected) - (placed[a].icao === selected))
    const sides = new Map()
    if (names === 'on') {
      labelSides(order.map(i => {
        const { x, y } = map.latLngToContainerPoint([placed[i].place.lat, placed[i].place.lon])
        return { x, y, width: labels[i].length * LABEL_PX + 12 }
      }), map.getSize()).forEach((side, k) => sides.set(order[k], side))
    }
    placed.forEach((row, i) => {
      const { place } = row
      const chosen = row.icao === selected
      const at = [place.lat, place.lon]
      for (const { carried, points } of trails === 'on' ? splitTrail(row.trail) : []) {
        L.polyline(points.map(p => [p.lat, p.lon]), {
          color: COLOR[place.grade], weight: chosen ? 2 : 1, opacity: (chosen ? 0.9 : 0.4) * (carried ? 0.6 : 1),
          dashArray: carried ? '3 5' : null, interactive: false,
        }).addTo(aircraft)
      }
      if (chosen) L.polygon(errorEllipse(place), {
        dashArray: place.basis === 'carried' ? '3 5' : null,
        color: COLOR[place.grade], weight: 1, opacity: 0.9, fillOpacity: 0.12, interactive: false,
      }).addTo(aircraft)
      const compared = chosen ? lastCompared(row) : null
      if (compared) {
        const { known } = compared
        const track = row.trail.filter(p => p.known).map(p => [p.known.lat, p.known.lon])
        if (track.length > 1 && trails === 'on') {
          L.polyline(track, { color: COLOR.known, weight: 1, opacity: 0.6, interactive: false }).addTo(aircraft)
        }
        L.polyline([[compared.lat, compared.lon], [known.lat, known.lon]], {
          color: COLOR.known, weight: 1.5, dashArray: '2 4', interactive: false,
        }).addTo(aircraft)
        mark('known', [known.lat, known.lon], KNOWN_ICON,
          `${describeSource(known)} position, ${formatKnown(known.off_km)} from estimate`, null,
          { zIndexOffset: 400, keyboard: false, alt: '' })
      }
      const label = document.createElement('span')
      label.textContent = labels[i]
      mark(row.icao, at, markerIcon(place, place.grade, chosen, now - place.ts > 30), label, sides.get(i) ?? null,
        { alt: name(row), zIndexOffset: chosen ? 500 : 0 }, () => onSelect(row.icao))
    })
    for (const key of gone) {
      markers.current.get(key).remove()
      markers.current.delete(key)
    }
    if (!framed.current && placed.length) {
      framed.current = true
      fit(map, receiver, placed)
    }
  }, [rows, selected, receiver, onSelect, now, names, trails, moved])

  useEffect(() => {
    const { evidence } = layers.current
    evidence.clearLayers()
    if (!detail || radars === 'off') return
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
      L.circleMarker([radar.lat, radar.lon], { radius: 4, color: TEXT, weight: 1.5, fillColor: INSET, fillOpacity: 1 })
        .bindTooltip(label, { permanent: true, direction: 'top', className: styles.radarLabel }).addTo(evidence)
    }
  }, [detail, radarName, radars])

  // Bring a newly chosen aircraft into view, once.
  const target = useRef(null)
  target.current = place
  useEffect(() => {
    const { map } = layers.current
    if (target.current && !map.getBounds().pad(-0.1).contains([target.current.lat, target.current.lon])) {
      map.panTo([target.current.lat, target.current.lon])
    }
  }, [selected])

  useEffect(() => { if (!selected) setFollow(false) }, [selected])
  useEffect(() => {
    if (following) layers.current.map.panTo([place.lat, place.lon])
  }, [following, place?.lat, place?.lon])

  const choice = (label, value, set) =>
    <label><input type="checkbox" checked={value === 'on'} onChange={e => set(e.target.checked ? 'on' : 'off')} /> {label}</label>
  const fitAll = () => {
    setFollow(false)
    fit(layers.current.map, receiver, rows.filter(row => row.place))
  }
  return <>
    <div className={styles.controls} role="group" aria-label="Map options">
      {choice('Names', names, setNames)}
      {choice('Trails', trails, setTrails)}
      {selected && choice('Show radars used', radars, setRadars)}
      {place && <label><input type="checkbox" checked={follow} onChange={e => setFollow(e.target.checked)} /> Follow</label>}
      <button type="button" onClick={fitAll}>Fit all</button>
    </div>
    <div ref={container} className={styles.map} role="region" aria-label="Map of located aircraft" />
    <Legend />
  </>
}

function fit(map, receiver, placed) {
  map.fitBounds(L.latLngBounds([[receiver.lat, receiver.lon], ...placed.map(r => [r.place.lat, r.place.lon])]),
    { padding: [40, 40], maxZoom: 9, animate: false })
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

function Detail({ row, detail, failed, radarName, onOpen, onClose, now }) {
  const { place } = row
  const current = isPlaced(row)
  const compared = lastCompared(row)
  const height = describeAltitude(row, now)
  const evidence = detail ? radarEvidence(detail, radarName) : []
  return (
    <section className={styles.detail} aria-label={`Details for ${name(row)}`}>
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
          <dd>{place ? `${place.lat.toFixed(3)}, ${place.lon.toFixed(3)}` : '—'}</dd>
        </div>
        <div><dt>Last measured</dt><dd>{place ? describeMeasured(place, now) : '—'}</dd></div>
        <div><dt>Estimated error</dt><dd>{place ? formatError(place.error_km) : '—'}</dd></div>
        <div>
          <dt>{row.why === 'check' ? 'Error against ADS-B' : 'Difference from MLAT'}</dt>
          <dd>{compared
            ? `${formatKnown(compared.known.off_km)}, ${formatAge(now - compared.ts)} ago`
            : place && row.why === 'mlat' ? 'Waiting for MLAT' : '—'}</dd>
        </div>
        <div>
          <dt>Altitude</dt>
          <dd>{height
            ? `${height.text}${height.age ? `, ${height.age}` : ''}${row.maybe_ground ? ', may be on the ground' : ''}`
            : row.height_km != null ? `About ${(Math.round(row.height_km / 0.3048) * 1000).toLocaleString()} ft (estimated)` : '—'}</dd>
        </div>
        <div><dt>Motion</dt><dd>{place ? `${Math.round(speedKt(place))} kt towards ${Math.round(headingDeg(place))}°` : '—'}</dd></div>
      </dl>
      {current && place.basis === 'carried' && <p className={styles.reason}>
        Projected from its last course. Nothing has measured it for {formatAge(measuredAge(place, now))}.
      </p>}
      {current && place.basis === 'clusters' && <p className={styles.reason}>
        Located by when it answers as each radar’s beam passes. Usually 1 to 3 nm off; about one in fifty is far off.
      </p>}
      {current && place.basis === 'combined' && <p className={styles.reason}>
        Located from several weak measurements taken together.
      </p>}
      {!current && <p className={styles.reason}>{describeUnplaced(row)}{place ? '. Last known position shown.' : '.'}{isSender(row) && ` ${describeWait(row)}.`}</p>}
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
          {!evidence.length && <tr><td colSpan={4}>{detail ? (row.bursts ? 'No measurements yet from the replies heard' : 'No radar replies in the last 30 s')
            : failed ? 'Could not load the radars used. Retrying.' : 'Loading…'}</td></tr>}
        </tbody>
      </table>
    </section>
  )
}

function Row({ row, selected, onSelect, now }) {
  const compared = isPlaced(row) ? lastCompared(row) : null
  const height = describeAltitude(row, now)
  const about = [row.type_code, row.military && 'military', row.heard_s > 15 && row.why !== 'check' && `heard ${formatAge(row.heard_s)} ago`]
  return (
    <tr className={selected ? styles.selected : undefined}>
      <th scope="row">
        <button type="button" aria-pressed={selected} onClick={() => onSelect(selected ? null : row.icao)}>{name(row)}</button>
        <small>{about.filter(Boolean).join(', ')}</small>
      </th>
      {isPlaced(row) ? <>
        <td>
          <span className={styles[row.grade]}>{formatError(row.place.error_km)}</span>
          <small>{GRADES[row.grade].label}, {describeSources(row)}</small>
        </td>
        <td>{describeMeasured(row.place, now)}</td>
        <td>{compared ? <>{formatKnown(compared.known.off_km)}
          <small>from {describeSource(compared.known)}, {formatAge(now - compared.ts)} ago</small></> : '—'}</td>
      </> : <td colSpan={3}>{describeUnplaced(row)}<small>{describeWait(row)}</small></td>}
      <td className={styles.altitude}>{height ? <>{height.text}{height.age && <small>{height.age}</small>}</> : '—'}</td>
    </tr>
  )
}

// Rows behind one line that says how many there are.
function Group({ label, rows, selected, onSelect, now }) {
  const [open, setOpen] = useState(false)
  if (!rows.length) return null
  return <tbody>
    <tr><th scope="rowgroup" colSpan={5} className={styles.group}>
      <button type="button" aria-expanded={open} onClick={() => setOpen(!open)}>{label}</button>
    </th></tr>
    {open && rows.map(r => <Row key={r.icao} row={r} selected={r.icao === selected} onSelect={onSelect} now={now} />)}
  </tbody>
}

export default function LocalisePage({ onSelectIcao }) {
  const { status, aircraft, checks, failed, loadedAt } = useSyncExternalStore(store.subscribe, store.current)
  const { radars } = useRadarTracks()
  const [selected, setSelected] = useUrlState('aircraft', null, icaoAddress)
  const [view, setView] = useUrlState('view', 'live', ['live', 'accuracy'])
  const mapBox = useRef(null)
  const read = useDetail(selected)
  const latest = read?.data ?? null

  const radarName = useMemo(() => {
    const known = new Map((radars ?? []).map(radar => [radar.id, radarLabel(radar)]))
    return radar => known.get(radar.id) ?? codeName(radar.code)
  }, [radars])
  const rows = useMemo(() => sortAircraft(aircraft ?? []), [aircraft])
  const listed = rows.find(r => r.icao === selected)
  // A check leaves the list after two minutes; what was read of it stays until it is closed.
  const row = listed ?? checks?.find(r => r.icao === selected)
    ?? (latest?.icao === selected && latest.why === 'check' ? latest : undefined)
  // What an accuracy check rested on says nothing about the same aircraft once it is placed for real.
  const detail = row && latest && (latest.why === 'check') === (row.why === 'check') ? latest : null
  // One that leaves the list is let go, or it would stay chosen with nothing to show for it. A check may leave
  // before its details are read.
  const shown = useRef(null)
  useEffect(() => {
    if (!selected || row?.why === 'check') shown.current = null
    else if (row) shown.current = selected
    else if (shown.current === selected && !failed) setSelected(null)
  }, [row, selected, failed, setSelected])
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
  const placed = rows.filter(isPlaced)
  // On a narrow screen the list is below the map and the details, which may be out of sight.
  const choose = icao => {
    setSelected(icao)
    if (icao && window.matchMedia('(max-width: 1000px)').matches) {
      requestAnimationFrame(() => mapBox.current?.scrollIntoView({ block: 'start', behavior: 'smooth' }))
    }
  }
  return (
    <main className={styles.main}>
      <div className={styles.bar}>
        <p>
          Aircraft without an ADS-B position: <strong>{counts.located} located</strong>, {counts.projected} projected, {counts.unplaced} without a position
          {counts.idle > 0 && `, ${counts.idle} not answering radars`}
          {counts.senders > 0 && `, ${counts.senders} with ADS-B but no position now`}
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
              <th scope="col">Aircraft</th><th scope="col">Estimated error</th><th scope="col">Last measured</th>
              <th scope="col">Difference</th><th scope="col" className={styles.altitude}>Altitude</th>
            </tr></thead>
            <tbody>
              {placed.map(r => <Row key={r.icao} row={r} selected={r.icao === selected} onSelect={choose} now={now} />)}
              {!placed.length && !notice && !failed && <tr><td colSpan={5} className={styles.empty}>
                {rows.length ? 'No aircraft located now' : 'No aircraft without ADS-B'}
              </td></tr>}
            </tbody>
            <Group label={`${counts.unplaced} without a position`} rows={rows.filter(r => !isPlaced(r) && !isIdle(r) && !isSender(r))}
              selected={selected} onSelect={choose} now={now} />
            <Group label={`${counts.idle} not answering radars now`} rows={rows.filter(isIdle)}
              selected={selected} onSelect={choose} now={now} />
            <Group label={`${counts.senders} with ADS-B but no position now`} rows={rows.filter(isSender)}
              selected={selected} onSelect={choose} now={now} />
            <Group label={`Accuracy checks (${Math.min(checks?.length ?? 0, CHECKS_SHOWN)})`} rows={(checks ?? []).slice(0, CHECKS_SHOWN)}
              selected={selected} onSelect={choose} now={now} />
          </table>
          <p className={styles.hint}>In checks against ADS-B, about nine in ten positions are within their estimated error.</p>
        </div>
        <div className={styles.side}>
          <div ref={mapBox} className={styles.mapBox}>
            <LocaliseMap receiver={status.receiver} rows={onMap} selected={selected} detail={detail}
              radarName={radarName} onSelect={setSelected} now={now} />
          </div>
          {row
            ? <Detail row={row} detail={detail} failed={read?.failed} radarName={radarName} onOpen={onSelectIcao} onClose={() => setSelected(null)} now={now} />
            : null}
        </div>
      </div>
      <MeasuredErrors label="Accuracy against ADS-B" check={status.self_check}>
        {status.self_check.tried ? `${status.self_check.all.n.toLocaleString()} of ${status.self_check.tried.toLocaleString()} located` : 'No checks yet'}
      </MeasuredErrors>
      <MeasuredErrors label="Difference from MLAT" check={status.mlat_check}>
        {status.mlat_check.all.n ? `${status.mlat_check.aircraft} aircraft` : 'No checks yet'}
      </MeasuredErrors>
      <p className={styles.hint}>
        {status.radars} radars available
        {status.pulse_sequences?.in_step > 0 && `, ${status.pulse_sequences.in_step} with a known pulse pattern`}
      </p>
      </>}
    </main>
  )
}
