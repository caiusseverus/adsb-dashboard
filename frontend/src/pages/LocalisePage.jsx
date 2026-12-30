// Aircraft that send no ADS-B position, with or without MLAT, placed from their replies to radars. The answers stay on this page.
import { useEffect, useLayoutEffect, useMemo, useRef, useState, useSyncExternalStore } from 'react'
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
  GRADES, countGrades, describeAltitude, describeMeasured, describeMiss, describeSource, describeSources, describeState, describeUnplaced, describeWait, describeWhy, describeWithin,
  errorEllipse, formatAge, formatError, formatKnown, headingDeg, isPlaced, isSender, labelSides, lastCompared, measuredAge, nameOf, radarEvidence, sortAircraft, speedKt, splitTrail,
} from '../utils/localise'
import styles from './LocalisePage.module.css'
import { useUrlState } from '../hooks/useUrlState'
import { formatOperator } from '../utils/formatOperator'
import { icaoAddress } from '../utils/address'
import { BG, INSET, SELECT, TEXT } from '../utils/theme'

const POLL_MS = 5000
const COLOR = { good: '#3fb950', rough: '#d29922', path: '#93dfed', bearing: '#bc8cff', off: '#6e7681', known: TEXT }
const CHECKS_SHOWN = 10

function readAnswer(data) {
  if (!data?.status || !Array.isArray(data.aircraft)) throw new Error('Unexpected answer')
  return data
}
const store = createPollingStore('/api/localise', POLL_MS, readAnswer, { status: null, aircraft: null, checks: null })
const idle = { subscribe: () => () => {}, current: () => null }

function useDetail(icao) {
  const detail = useMemo(() => icao
    ? createPollingStore(`/api/localise/aircraft/${icao}`, POLL_MS, data => ({ data }), { data: null })
    : idle, [icao])
  return useSyncExternalStore(detail.subscribe, detail.current)
}

const ARROW = 'M0,-9 L6,7 L0,3.5 L-6,7 Z'

// Shape carries the grade as well as colour: filled for good, open for rough, broken for one only carried on.
function symbolOf(place, grade) {
  const good = grade === 'good'
  return {
    turn: speedKt(place) > 40 ? Math.round(headingDeg(place)) : null,
    fill: good ? COLOR.good : INSET, stroke: good ? BG : COLOR[grade], width: good ? 1 : 2,
    dash: place.basis === 'carried' ? '5 1.8' : null,
  }
}

function markerIcon(place, grade, selected, old) {
  const { turn, fill, stroke, width, dash } = symbolOf(place, grade)
  const shape = turn == null ? '<circle r="5"/>' : `<path transform="rotate(${turn})" d="${ARROW}"/>`
  return L.divIcon({
    className: '', iconSize: [28, 28], iconAnchor: [14, 14],
    html: `<svg viewBox="-14 -14 28 28" width="28" height="28" opacity="${old ? 0.45 : 1}">
      ${selected ? `<circle r="12.5" fill="none" stroke="${SELECT}" stroke-width="2"/>` : ''}
      <g fill="${fill}" stroke="${stroke}" stroke-width="${width}" ${dash ? `stroke-dasharray="${dash}"` : ''} stroke-linejoin="round">${shape}</g></svg>`,
  })
}

// The same symbol beside the aircraft's name.
function Symbol({ place, grade }) {
  if (!place || !COLOR[grade]) return <span />
  const { turn, fill, stroke, width, dash } = symbolOf(place, grade)
  return <svg viewBox="-12 -12 24 24" width="22" height="22" aria-hidden="true">
    <g fill={fill} stroke={stroke} strokeWidth={width} strokeDasharray={dash ?? undefined} strokeLinejoin="round">
      {turn == null ? <circle r="5" /> : <path d={ARROW} transform={`rotate(${turn})`} />}
    </g>
  </svg>
}

// Where ADS-B or MLAT had the aircraft: a square, so it cannot be taken for a place worked out here.
const KNOWN_ICON = L.divIcon({
  className: '', iconSize: [16, 16], iconAnchor: [8, 8],
  html: `<svg viewBox="-8 -8 16 16" width="16" height="16"><rect x="-4.5" y="-4.5" width="9" height="9"
    fill="${INSET}" stroke="${COLOR.known}" stroke-width="2"/></svg>`,
})

const LABEL_PX = 6.6  // about the width of a letter on the map

function Legend({ radars }) {
  const moving = { east_m_s: 100, north_m_s: 100 }
  const line = color => <svg viewBox="0 0 20 4" width="20" height="4" aria-hidden="true"><path d="M0,2 H20" stroke={color} strokeWidth="2" /></svg>
  const entries = [
    ['Good', <Symbol place={moving} grade="good" />],
    ['Rough', <Symbol place={moving} grade="rough" />],
    ['Projected', <Symbol place={{ ...moving, basis: 'carried' }} grade="rough" />],
    ['ADS-B or MLAT position', <svg viewBox="-12 -12 24 24" width="22" height="22" aria-hidden="true">
      <rect x="-4.5" y="-4.5" width="9" height="9" fill={INSET} stroke={COLOR.known} strokeWidth="2" /></svg>],
    ...radars ? [['Bearing from a radar', line(COLOR.bearing)], ['Range from a radar', line(COLOR.path)]] : [],
  ]
  return <ul className={styles.legend} aria-label="Map symbols">
    {entries.map(([label, shape]) => <li key={label}>{shape}{label}</li>)}
  </ul>
}

// How much of the map's left side the panel covers. On a narrow screen it is below the map instead.
function coveredBy(panel) {
  return panel && getComputedStyle(panel).position === 'absolute' ? panel.offsetLeft + panel.offsetWidth : 0
}

// Moves the map so that a place is in the middle of what the panel leaves free.
function centre(map, panel, place) {
  const point = map.project([place.lat, place.lon]).subtract([coveredBy(panel) / 2, 0])
  map.panTo(map.unproject(point))
}

function bringIntoView(map, panel, place) {
  const { x, y } = map.latLngToContainerPoint([place.lat, place.lon]), size = map.getSize()
  if (x < coveredBy(panel) + 30 || x > size.x - 30 || y < 30 || y > size.y - 30) centre(map, panel, place)
}

function fit(map, panel, receiver, placed) {
  map.fitBounds(L.latLngBounds([[receiver.lat, receiver.lon], ...placed.map(r => [r.place.lat, r.place.lon])]),
    { paddingTopLeft: [coveredBy(panel) + 40, 40], paddingBottomRight: [40, 40], maxZoom: 9, animate: false })
}

// panel: the element of the list, which covers part of the map. fitRef: set to what shows all aircraft.
function LocaliseMap({ receiver, rows, selected, pointed, detail, radarName, onSelect, now, names, trails, radars, follow, setFollow, panel, fitRef }) {
  const container = useRef(null)
  const layers = useRef(null)
  const markers = useRef(new Map())   // kept between reads, so an open label stays open
  const framed = useRef(false)
  const [moved, setMoved] = useState(0)  // labels are placed anew when the map has moved
  const place = rows.find(row => row.icao === selected)?.place
  const following = follow && !!place
  const target = useRef(null)
  target.current = place

  useEffect(() => {
    const map = L.map(container.current, { center: [receiver.lat, receiver.lon], zoom: 7, zoomControl: false })
    L.control.zoom({ position: 'topright' }).addTo(map)
    L.tileLayer(darkTiles.url, darkTiles.options).addTo(map)
    L.circleMarker([receiver.lat, receiver.lon], { radius: 5, color: '#388bfd', weight: 2, fillOpacity: 0.3 })
      .bindTooltip('Receiver').addTo(map)
    layers.current = { map, evidence: L.layerGroup().addTo(map), aircraft: L.layerGroup().addTo(map) }
    map.on('moveend', () => setMoved(count => count + 1))
    map.on('dragstart', () => setFollow(false))
    map.on('keydown', event => { if (event.originalEvent.key.startsWith('Arrow')) setFollow(false) })
    const placed = markers.current
    const resize = new ResizeObserver(() => {
      map.invalidateSize()
      if (target.current) bringIntoView(map, panel.current, target.current)
    })
    resize.observe(container.current)
    return () => {
      resize.disconnect()
      closeMap(map)
      placed.clear()
      framed.current = false
    }
  }, [receiver.lat, receiver.lon, setFollow, panel])

  useEffect(() => {
    const { map, aircraft } = layers.current
    aircraft.clearLayers()
    const gone = new Set(markers.current.keys())
    const mark = (key, at, icon, label, side, options, onClick) => {
      gone.delete(key)
      let marker = markers.current.get(key)
      if (!marker) {
        marker = L.marker(at, { icon, ...options }).addTo(map)
        if (options.alt) marker.getElement().setAttribute('aria-label', options.alt)  // Leaflet names pictures only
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
    const labels = placed.map(row => [nameOf(row), describeAltitude(row, now)?.text, !isPlaced(row) && `${formatAge(measuredAge(row.place, now))} ago`].filter(Boolean).join(', '))
    const order = placed.map((_, i) => i).sort((a, b) => (placed[b].icao === selected) - (placed[a].icao === selected))
    const sides = new Map()
    if (names === 'on') {
      const covered = coveredBy(panel.current), size = map.getSize()
      labelSides(order.map(i => {
        const { x, y } = map.latLngToContainerPoint([placed[i].place.lat, placed[i].place.lon])
        return { x: x - covered, y, width: labels[i].length * LABEL_PX + 12 }
      }), { x: size.x - covered, y: size.y }).forEach((side, k) => sides.set(order[k], side))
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
        { alt: nameOf(row), zIndexOffset: chosen ? 500 : 0 }, () => onSelect(row.icao))
    })
    for (const key of gone) {
      markers.current.get(key).remove()
      markers.current.delete(key)
    }
    if (!framed.current && placed.length) {
      framed.current = true
      fit(map, panel.current, receiver, placed)
    }
  }, [rows, selected, receiver, onSelect, now, names, trails, moved, panel])

  // The aircraft whose row is under the pointer.
  useEffect(() => {
    const element = markers.current.get(pointed)?.getElement()
    element?.classList.add(styles.pointed)
    return () => element?.classList.remove(styles.pointed)
  }, [pointed, rows])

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
  useEffect(() => {
    if (target.current) bringIntoView(layers.current.map, panel.current, target.current)
  }, [selected, panel])

  useEffect(() => { if (!selected) setFollow(false) }, [selected, setFollow])
  useEffect(() => {
    if (following) centre(layers.current.map, panel.current, target.current)
  }, [following, place?.lat, place?.lon, panel])

  useEffect(() => {
    fitRef.current = () => {
      setFollow(false)
      fit(layers.current.map, panel.current, receiver, rows.filter(row => row.place))
    }
  })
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

// known: what the live list says of the aircraft, or null.
function Detail({ row, known, detail, failed, radarName, onOpen, onBack, now, follow, setFollow, radars, setRadars }) {
  const { place } = row
  const current = isPlaced(row)
  const compared = lastCompared(row)
  const height = describeAltitude(row, now)
  const model = known?.type_desc || known?.type_full_name
  const type = model && row.type_code ? `${model} (${row.type_code})` : model || row.type_code
  const evidence = detail ? radarEvidence(detail, radarName) : []
  return (
    <section className={styles.detail} aria-label={`Details for ${nameOf(row)}`}>
      <button type="button" className={styles.back} onClick={onBack}>All aircraft</button>
      <header>
        <Symbol place={place} grade={place?.grade} />
        <h2>{nameOf(row)}</h2>
        <span>{[known?.registration !== nameOf(row) && known?.registration, row.military && 'military'].filter(Boolean).join(', ')}</span>
      </header>
      {type && <p>{type}</p>}
      {known?.operator && <p>{formatOperator(known.operator)}</p>}
      {failed && detail && <p className={styles.notice} role="status">Not updating. Retrying.</p>}
      {current
        ? <p className={styles.quality}><Quality row={row} now={now} /></p>
        : <p className={styles.reason}>{describeUnplaced(row)}{place ? `. Last position ${formatAge(measuredAge(place, now))} ago.` : '.'}{isSender(row) && ` ${describeWait(row)}.`}</p>}
      {current && place.basis === 'carried' && <p className={styles.reason}>
        Projected from its last course. Nothing has measured it since.
      </p>}
      {current && place.basis === 'clusters' && <p className={styles.reason}>
        Located by when it answers as each radar’s beam passes. Usually 1 to 3 nm off; about one in fifty is far off.
      </p>}
      {current && place.basis === 'combined' && <p className={styles.reason}>
        Located from several weak measurements taken together.
      </p>}
      <div className={styles.actions}>
        {place && <button type="button" aria-pressed={follow} onClick={() => setFollow(!follow)}>Follow</button>}
        <button type="button" aria-pressed={radars === 'on'} onClick={() => setRadars(radars === 'on' ? 'off' : 'on')}>Show radars</button>
        <button type="button" onClick={() => onOpen(row.icao)}>Aircraft details</button>
      </div>
      <dl className={styles.facts}>
        <div>
          <dt>Altitude</dt>
          <dd>{height
            ? `${height.text}${height.age ? `, ${height.age}` : ''}${row.maybe_ground ? ', may be on the ground' : ''}`
            : row.height_km != null ? `About ${(Math.round(row.height_km / 0.3048) * 1000).toLocaleString()} ft (estimated)` : '—'}</dd>
        </div>
        <div><dt>Motion</dt><dd>{place ? `${Math.round(speedKt(place))} kt towards ${Math.round(headingDeg(place))}°` : '—'}</dd></div>
        <div>
          <dt>{row.why === 'check' ? 'Error against ADS-B' : 'Difference from MLAT'}</dt>
          <dd>{compared
            ? `${formatKnown(compared.known.off_km)}, ${formatAge(now - compared.ts)} ago`
            : place && row.why === 'mlat' ? 'Waiting for MLAT' : '—'}</dd>
        </div>
        <div>
          <dt>Position</dt>
          <dd>{place ? `${place.lat.toFixed(3)}, ${place.lon.toFixed(3)}` : '—'}</dd>
        </div>
        <div><dt>ICAO</dt><dd>{row.icao}</dd></div>
        <div><dt>ADS-B status</dt><dd>{describeWhy(row.why)}</dd></div>
      </dl>
      <details className={styles.how}>
        <summary>How it was located</summary>
        {current && <p>Uses {describeSources(row)}.</p>}
        <table className={styles.evidence}>
          <caption>Radars used in the last 30 s, with difference from the position</caption>
          <thead><tr>
            <th scope="col">Radar</th><th scope="col">Sweeps</th><th scope="col">Bearing</th><th scope="col">Range</th>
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
      </details>
    </section>
  )
}

const aboutOf = row => [row.type_code, row.military && 'military'].filter(Boolean).join(', ')

// How good and how fresh the place of a located aircraft is, in one line.
function Quality({ row, now }) {
  const { place, grade } = row
  return place.basis === 'carried'
    ? <>{describeMeasured(place, now)} · {describeWithin(place.error_km)}</>
    : <><span className={styles[grade]}>{GRADES[grade].label}</span> · {describeWithin(place.error_km)} · {describeMeasured(place, now)}</>
}

function Row({ row, onSelect, onPoint, now }) {
  const height = describeAltitude(row, now)
  const placed = isPlaced(row)
  return (
    <li>
      <button type="button" data-icao={row.icao} className={styles.row} onClick={() => onSelect(row.icao)}
        onMouseEnter={() => onPoint(row.icao)} onMouseLeave={() => onPoint(null)}
        onFocus={() => onPoint(row.icao)} onBlur={() => onPoint(null)}>
        <Symbol place={row.place} grade={row.place?.grade} />
        <span><strong>{nameOf(row)}</strong> {aboutOf(row)}</span>
        <span>{height && <>{height.age && <small>{height.age} </small>}{height.text}</>}</span>
        <span className={styles.second}>{placed ? <Quality row={row} now={now} />
          : [describeUnplaced(row), row.place ? `last position ${formatAge(measuredAge(row.place, now))} ago`
            : row.heard_s > 15 && `heard ${formatAge(row.heard_s)} ago`].filter(Boolean).join(' · ')}</span>
      </button>
    </li>
  )
}

// The aircraft placed lately whose real position is known. Each opens on the map.
function RecentChecks({ checks, onSelect }) {
  if (!checks.length) return null
  return (
    <table className={`${styles.evidence} ${styles.checks}`}>
      <caption>Latest checks against ADS-B</caption>
      <thead><tr>
        <th scope="col">Aircraft</th><th scope="col">Error</th><th scope="col">Estimated error</th><th scope="col">Located from</th>
      </tr></thead>
      <tbody>{checks.map(row => {
        const compared = isPlaced(row) ? lastCompared(row) : null
        return <tr key={row.icao}>
          <th scope="row"><button type="button" data-kind="text" onClick={() => onSelect(row.icao)}>{nameOf(row)}</button> {aboutOf(row)}</th>
          <td>{compared ? formatKnown(compared.known.off_km) : '—'}</td>
          <td>{isPlaced(row) ? formatError(row.place.error_km) : '—'}</td>
          <td>{isPlaced(row) ? describeSources(row) : describeUnplaced(row)}</td>
        </tr>
      })}</tbody>
    </table>
  )
}

export default function LocalisePage({ live, onSelectIcao }) {
  const { status, aircraft, checks, failed, loadedAt } = useSyncExternalStore(store.subscribe, store.current)
  const { radars } = useRadarTracks()
  const [selected, setSelected] = useUrlState('aircraft', null, icaoAddress)
  const [view, setView] = useUrlState('view', 'live', ['live', 'accuracy'])
  const [names, setNames] = useUrlState('names', 'on', ['on', 'off'])
  const [trails, setTrails] = useUrlState('trails', 'on', ['on', 'off'])
  const [radarLines, setRadarLines] = useUrlState('radars', 'off', ['on', 'off'])
  const [follow, setFollow] = useState(false)
  const [pointed, setPointed] = useState(null)
  const [restOpen, setRestOpen] = useState(false)
  const panel = useRef(null)
  const fitAll = useRef(null)
  const listScroll = useRef(0)
  const focusNext = useRef(null)  // 'back' or an address, after a choice made in the panel
  const read = useDetail(selected)
  const latest = read?.data ?? null

  const radarName = useMemo(() => {
    const known = new Map((radars ?? []).map(radar => [radar.id, radarLabel(radar)]))
    return radar => known.get(radar.id) ?? codeName(radar.code)
  }, [radars])
  const rows = useMemo(() => sortAircraft(aircraft ?? []), [aircraft])
  const listed = rows.find(r => r.icao === selected)
  // A check leaves the list after two minutes; what was read of it stays until it is closed.
  // Kept while it is chosen: the live list may let go of an aircraft before this page does.
  const lastKnown = useRef(null)
  lastKnown.current = live?.find(r => r.icao === selected) ?? lastKnown.current
  const known = lastKnown.current?.icao === selected ? lastKnown.current : null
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
  const opened = row?.icao ?? null

  // The panel holds the list or one aircraft. Going back finds the list where it was left.
  useLayoutEffect(() => {
    if (!panel.current) return
    panel.current.scrollTop = opened ? 0 : listScroll.current
    const next = focusNext.current
    focusNext.current = null
    if (next) panel.current.querySelector(next === 'back' ? `.${styles.back}` : `[data-icao="${next}"]`)?.focus({ preventScroll: true })
  }, [opened, view])

  if (!status) {
    return <main className={styles.accuracy}><p className={styles.notice} role="status">
      {failed ? 'Cannot reach the dashboard server. Retrying.' : 'Loading…'}
    </p></main>
  }
  const notice = describeState(status)
  if (status.state === 'unavailable') {
    return <main className={styles.accuracy}><p className={styles.notice}>{notice}</p></main>
  }
  const counts = countGrades(rows)
  const located = rows.filter(isPlaced), rest = rows.filter(r => !isPlaced(r))
  const choose = icao => {
    focusNext.current = 'back'
    setPointed(null)
    setSelected(icao)
  }
  const back = () => {
    focusNext.current = selected
    setSelected(null)
  }
  const list = shown => <ul>{shown.map(r => <Row key={r.icao} row={r} onSelect={choose} onPoint={setPointed} now={now} />)}</ul>
  const toggle = (label, value, set) =>
    <button type="button" aria-pressed={value === 'on'} onClick={() => set(value === 'on' ? 'off' : 'on')}>{label}</button>
  return (
    <main className={styles.page}>
      <div className={styles.toolbar}>
        <div className={styles.views} role="group" aria-label="View">
          {[['live', 'Live'], ['accuracy', 'Accuracy']].map(([key, label]) =>
            <button key={key} type="button" aria-pressed={view === key} onClick={() => setView(key)}>{label}</button>)}
        </div>
        <p><span className={styles.about}>Aircraft without an ADS-B position: </span><strong>{counts.located} located</strong>
          {counts.projected > 0 && `, ${counts.projected} projected`}{counts.unplaced > 0 && `, ${counts.unplaced} not located`}</p>
        {view === 'live' && <div className={styles.options} role="group" aria-label="Map options">
          {toggle('Names', names, setNames)}
          {toggle('Trails', trails, setTrails)}
          <button type="button" onClick={() => fitAll.current?.()}>Fit all</button>
        </div>}
      </div>
      {(notice || failed) && <p className={styles.notice} role="status">
        {failed ? `Not updated since ${fmtClock(loadedAt / 1000)}. Retrying.` : notice}
      </p>}
      {view === 'accuracy' ? <div className={styles.accuracy}>
        <div className={styles.recent}>
          <div>
            <MeasuredErrors label="Accuracy against ADS-B" check={status.self_check}>
              {status.self_check.tried ? `${status.self_check.all.n.toLocaleString()} of ${status.self_check.tried.toLocaleString()} located` : 'No checks yet'}
            </MeasuredErrors>
            <MeasuredErrors label="Difference from MLAT" check={status.mlat_check}>
              {status.mlat_check.all.n ? `${status.mlat_check.aircraft} aircraft` : 'No checks yet'}
            </MeasuredErrors>
            <p className={styles.hint}>
              In checks against ADS-B, about nine in ten positions are within their estimated error.
              {' '}{status.radars} radars available
              {status.pulse_sequences?.in_step > 0 && `, ${status.pulse_sequences.in_step} with a known pulse pattern`}.
            </p>
          </div>
          <RecentChecks checks={(checks ?? []).slice(0, CHECKS_SHOWN)} onSelect={icao => { setSelected(icao); setView('live') }} />
        </div>
        <LocaliseAccuracy receiver={status.receiver} />
      </div> : <>
        <div className={styles.mapArea}>
          <div className={styles.mapWrap}>
            <LocaliseMap receiver={status.receiver} rows={onMap} selected={selected} pointed={pointed} detail={detail}
              radarName={radarName} onSelect={setSelected} now={now} names={names} trails={trails} radars={radarLines}
              follow={follow} setFollow={setFollow} panel={panel} fitRef={fitAll} />
          </div>
          <div ref={panel} className={styles.panel} onScroll={row ? undefined : e => { listScroll.current = e.currentTarget.scrollTop }}>
            {row
              ? <Detail row={row} known={known} detail={detail} failed={read?.failed} radarName={radarName} onOpen={onSelectIcao} onBack={back} now={now}
                  follow={follow} setFollow={setFollow} radars={radarLines} setRadars={setRadarLines} />
              : <section aria-label="Aircraft">
                  {located.length > 0 ? list(located)
                    : <p className={styles.empty}>{rows.length ? 'No aircraft located now' : 'No aircraft without an ADS-B position'}</p>}
                  {rest.length > 0 && <>
                    <button type="button" className={styles.group} aria-expanded={restOpen} onClick={() => setRestOpen(!restOpen)}>Not located ({rest.length})</button>
                    {restOpen && list(rest)}
                  </>}
                </section>}
          </div>
        </div>
        <Legend radars={!!row && radarLines === 'on'} />
      </>}
    </main>
  )
}
