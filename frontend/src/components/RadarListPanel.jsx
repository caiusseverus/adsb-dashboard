import { useCallback, useEffect, useRef, useState } from 'react'
import L from 'leaflet'
import 'leaflet/dist/leaflet.css'
import { darkTiles, satelliteTiles } from '../utils/mapTiles'
import { DEFAULT_METHOD, SERIES, mapCentres, methodPoint } from '../utils/radarPosition'
import { drawComparison, mapPoints, PositionControls, useMapPositions } from './RadarMapPositions'
import RadarDetail from './RadarDetail'
import { reloadRadarTracks, useRadarTracks } from '../hooks/useRadarTracks'
import { radarSpread, radarsKml, spreadTooltipLines, textTooltip } from '../utils/radarEllipses'
import { MAX_FEATURES, MIN_ZOOM, OSM_MARKS, OVERPASS_URL, countFeatures, markSvg, overpassQuery, parseOverpass, summariseFeatures } from '../utils/osmTowers'
import { countRadars, countCopies, describePin, describeSync, formatAgo, formatKm, formatPosition, fromReceiver, parsePosition, pinEditorNote, pinRequest, radarLabel } from '../utils/radarList'
import pageStyles from '../pages/RadarPage.module.css'
import styles from './RadarListPanel.module.css'
import { codeName } from '../utils/codeName'
import { glideTo } from '../utils/theme'
import { useUrlState } from '../hooks/useUrlState'
import { wholeNumber } from '../utils/address'

const API_BASE = import.meta.env.PROD ? '' : 'http://localhost:8000'
const RADAR_COLOUR = '#bc8cff'
const SELECTED_COLOUR = '#f0883e'
const PIN_COLOURS = { good: '#3fb950', warn: '#d29922', none: '#8b949e' }
const OUTSIDE_COLOUR = '#d29922'
const DRAFT_COLOUR = '#39d0d8'
const PIN_ZOOM = 14 // close enough to see an antenna on the imagery
const PIN_RING = '#ffffff'

// Asks Overpass for radar-like features in the view. Started by a click, as the
// public server asks; its answer is kept until the next search or Clear.
function useOsmTowers() {
  const [state, setState] = useState({ status: 'idle', features: [], text: '' })
  const controllerRef = useRef(null)
  const search = useCallback(async bounds => {
    controllerRef.current?.abort()
    const controller = new AbortController()
    controllerRef.current = controller
    setState({ status: 'loading', features: [], text: 'Asking OpenStreetMap…' })
    try {
      const response = await fetch(OVERPASS_URL, {
        method: 'POST',
        body: new URLSearchParams({ data: overpassQuery(bounds) }),
        signal: controller.signal,
      })
      if (response.status === 429 || response.status >= 500) throw new Error('busy')
      if (!response.ok) throw new Error(`HTTP ${response.status}`)
      const answer = await response.json()
      const features = parseOverpass(answer)
      setState({ status: 'done', features, text: summariseFeatures(features, (answer.elements?.length ?? 0) >= MAX_FEATURES) })
    } catch (error) {
      if (controller.signal.aborted) return
      setState({
        status: 'error', features: [],
        text: error.message === 'busy' ? 'OpenStreetMap search is busy. Try again in a minute.' : 'The OpenStreetMap search failed.',
      })
    }
  }, [])
  const clear = useCallback(() => {
    controllerRef.current?.abort()
    setState({ status: 'idle', features: [], text: '' })
  }, [])
  return { ...state, search, clear }
}

// The page's shared radar list (useRadarTracks).
function useRadars() {
  return { ...useRadarTracks(), reload: reloadRadarTracks }
}

// position is the panel's, so that a click on the map can fill it in. dirtyRef tells
// the panel whether there is anything to lose; viewing names another radar the
// page is showing, whose map clicks still place this radar's pin.
function PinEditor({ radar, position, setPosition, onSaved, onClose, dirtyRef, viewing, onBusy, missing }) {
  const editable = radar.pin ?? null
  const [note, setNote] = useState(editable?.note ?? '')
  const [initial] = useState(() => ({ position, note: editable?.note ?? '' }))
  dirtyRef.current = position !== initial.position || note !== initial.note
  const [busy, setBusyState] = useState(false)
  // The panel holds every other Edit while a save is under way, so its outcome always lands here,
  // and the fields and map picking are held too: what is sent is what the editor shows.
  const setBusy = value => {
    setBusyState(value)
    onBusy(value)
  }
  useEffect(() => () => onBusy(false), [onBusy])
  const [error, setError] = useState(null)
  const label = radarLabel(radar)

  async function send(pin) {
    setBusy(true)
    setError(null)
    try {
      const { path, options } = pinRequest(radar, pin)
      const response = await fetch(`${API_BASE}${path}`, options)
      if (!response.ok) throw new Error(`HTTP ${response.status}`)
      const { updated = true, persisted } = await response.json()
      if (!updated || !persisted) throw new Error('not saved')
      await onSaved()
      onClose()
    } catch {
      setError('The pin could not be saved. Please try again.')
      setBusy(false)
    }
  }

  function save(event) {
    event.preventDefault()
    const place = parsePosition(position)
    if (place) send({ ...place, note: note.trim() || null })
    else setError('Enter a latitude and longitude, such as 52.3316, 4.7178.')
  }

  function clear() {
    const name = editable.note ? `${editable.note}\n` : ''
    if (window.confirm(`Clear the pin of radar ${label}?\n\n${name}${editable.lat}, ${editable.lon}\n\nThis cannot be undone.`)) send(null)
  }

  return (
    <form className={styles.editor} onSubmit={save} aria-label={`Pin for radar ${label}`}>
      <div className={styles.editorTitle}>
        Pin for radar {label}
        <span>{pinEditorNote(radar)}</span>
      </div>
      <div className={styles.editorHint}>
        Click the map on the antenna to place the pin, or type its latitude and longitude. The new pin shows as a cyan ring.
      </div>
      {missing && (
        <div className={styles.editorWarning} role="status">
          Radar {label} is no longer in the list of radars, so this pin may not save. Cancel discards it.
        </div>
      )}
      {viewing && (
        <div className={styles.editorWarning} role="status">
          Showing radar {viewing}. Clicks on the map still place the pin for radar {label}.
        </div>
      )}
      <label>
        Latitude, longitude
        <input autoFocus className={pageStyles.controlInput} value={position} onChange={event => setPosition(event.target.value)} placeholder="52.3316, 4.7178" disabled={busy} />
      </label>
      <label>
        Name
        <input className={pageStyles.controlInput} value={note} onChange={event => setNote(event.target.value)} maxLength={500} disabled={busy} />
      </label>
      <div className={styles.editorButtons}>
        <button type="submit" className={pageStyles.actionButton} disabled={busy}>Save pin for {label}</button>
        {editable && <button type="button" className={pageStyles.actionButton} onClick={clear} disabled={busy}>Clear pin</button>}
        <button type="button" className={pageStyles.actionButton} onClick={onClose} disabled={busy}>Cancel</button>
      </div>
      {error && <div className={styles.error} role="alert">{error}</div>}
    </form>
  )
}

// The tower search's key: each kind's mark and how many were found.
function OsmKey({ counts }) {
  return (
    <>
      {Object.entries(OSM_MARKS).filter(([kind]) => kind !== 'named' || counts.named > 0).map(([kind, mark]) => (
        <span key={kind} className={styles.osmKeyItem}>
          <span className={styles.osmMark} dangerouslySetInnerHTML={{ __html: markSvg(kind) }} />
          {counts[kind]} {mark.label}
        </span>
      ))}
    </>
  )
}

// Saves the KML of every confirmed radar's fit spread, for Google Earth.
function downloadKml(radars) {
  const generated = new Date().toISOString()
  const blob = new Blob([radarsKml(radars, generated)], { type: 'application/vnd.google-earth.kml+xml' })
  const url = URL.createObjectURL(blob)
  const link = document.createElement('a')
  link.href = url
  link.download = `radar-fit-spreads-${generated.slice(0, 10)}.kml`
  document.body.appendChild(link)
  link.click()
  link.remove()
  setTimeout(() => URL.revokeObjectURL(url), 1000)
}

// While a pin is being placed (onPick set), a click anywhere on the map picks
// that place instead of selecting a radar, draft marks the pin so far, and the
// radar being pinned (editingId) shows its fits and its spread even with spreads
// off. Leaving returns the map to where it was.
// osmFeatures are the towers found in OpenStreetMap; while a pin is placed a
// click on one puts the pin on it. viewRef is given the map's bounds and zoom,
// and onZoom is told each new zoom.
// Two selections show at once: the selected code's radars are orange, and the radar open in
// the detail panel (shown) has a white ring. A tentative radar is drawn only while it is
// open, dashed, since its place rests on one or two fits.
// receiver (a position, or null) adds each radar's distance and bearing to its spread's tooltip.
// fitRequest ({ points, n }) moves the view to take in the given points; n changes each time.
function RadarMap({ radars, shown, method, snapshot, showFits, selectedIid, focus, onSelect, showSpreads, satellite, onPick, draft, draftLabel, editingId, osmFeatures, viewRef, onZoom, receiver, fitRequest }) {
  const mapRef = useRef(null)
  const layerRef = useRef(null)
  const spreadLayerRef = useRef(null)
  const draftLayerRef = useRef(null)
  const osmLayerRef = useRef(null)
  const pickRef = useRef(onPick)
  pickRef.current = onPick
  const tilesRef = useRef(null)
  const fittedRef = useRef(false)
  const pickingRef = useRef(false)
  pickingRef.current = onPick != null
  const select = useCallback(radar => {
    if (!pickingRef.current) onSelect(radar)
  }, [onSelect])

  const mapDivRef = useCallback(node => {
    if (node) {
      const map = L.map(node, { center: [51, 2], zoom: 5 })
      L.control.scale({ imperial: false, position: 'bottomleft' }).addTo(map)
      spreadLayerRef.current = L.layerGroup().addTo(map)
      layerRef.current = L.layerGroup().addTo(map)
      osmLayerRef.current = L.layerGroup().addTo(map)
      draftLayerRef.current = L.layerGroup().addTo(map)
      mapRef.current = map
      map.on('zoomend', () => onZoom?.(map.getZoom()))
      onZoom?.(map.getZoom())
      if (viewRef) {
        viewRef.current = () => {
          const bounds = map.getBounds()
          return { zoom: map.getZoom(), south: bounds.getSouth(), west: bounds.getWest(), north: bounds.getNorth(), east: bounds.getEast() }
        }
      }
    } else {
      mapRef.current?.remove()
      mapRef.current = null
      fittedRef.current = false
    }
  }, [])

  useEffect(() => {
    const tiles = satellite ? satelliteTiles : darkTiles
    const layer = L.tileLayer(tiles.url, tiles.options).addTo(mapRef.current)
    layer.bringToBack()
    tilesRef.current?.remove()
    tilesRef.current = layer
  }, [satellite])

  // Where 9 in 10 of each radar's recent fits land; amber where its pin is outside.
  // Every pin is a white ring; the radar being pinned also shows each of its fits.
  useEffect(() => {
    spreadLayerRef.current.clearLayers()
    for (const radar of radars) {
      if (radar.pin) {
        L.circleMarker([radar.pin.lat, radar.pin.lon], {
          radius: 3, color: PIN_RING, weight: 1.5, fill: false, interactive: false,
        }).addTo(spreadLayerRef.current)
      }
      const editing = radar.id != null && radar.id === editingId
      if (!showSpreads && !editing) continue
      const spread = radarSpread(radar)
      if (editing) {
        for (const fit of spread?.fits ?? []) {
          L.circleMarker([fit.lat, fit.lon], {
            radius: 3, color: RADAR_COLOUR, weight: 1, fillColor: RADAR_COLOUR, fillOpacity: 0.8, interactive: false,
          }).addTo(spreadLayerRef.current)
        }
      }
      if (!spread?.ellipse) continue
      const outside = spread.pin && !spread.pin.inside
      const colour = radar.iid === selectedIid ? SELECTED_COLOUR : outside ? OUTSIDE_COLOUR : RADAR_COLOUR
      L.polygon(spread.outline.map(p => [p.lat, p.lon]), {
        color: colour, weight: outside ? 2.5 : 1.5, opacity: 0.9, fillColor: colour, fillOpacity: 0.08,
      })
        .bindTooltip(textTooltip(spreadTooltipLines(radar, spread, fromReceiver(receiver, radar.place?.lat ?? radar.lat, radar.place?.lon ?? radar.lon))), { sticky: true })
        .on('click', () => select(radar))
        .addTo(spreadLayerRef.current)
    }
  }, [radars, selectedIid, select, showSpreads, editingId, receiver])

  useEffect(() => {
    layerRef.current.clearLayers()
    const tentative = shown && !shown.confirmed && shown.lat != null ? [shown] : []
    for (const radar of [...radars, ...tentative]) {
      const selected = radar.iid === selectedIid
      const centres = mapCentres(radar, snapshot.rows)
      const key = method === 'compare' ? DEFAULT_METHOD : method
      const missing = !centres[key]
      const point = methodPoint(radar, key, centres)
      const colour = method === DEFAULT_METHOD ? (selected ? SELECTED_COLOUR : RADAR_COLOUR)
        : missing ? '#9baab9' : SERIES.find(([id]) => id === key)[2]
      const dashed = !radar.confirmed
      const open = shown && radar.id === shown.id
      if (method !== DEFAULT_METHOD) drawComparison(layerRef.current, radar, centres, method, select, showFits, snapshot.history, open)
      L.circleMarker(point, {
        radius: selected ? 8 : 6, color: colour, weight: 2, fillColor: colour, fillOpacity: dashed ? 0.1 : 0.35,
        dashArray: dashed ? '3 3' : null,
      })
        .bindTooltip(radarLabel(radar) + (dashed ? ' (tentative)' : '') + (missing ? ' · R20' : ''), {
          permanent: true, direction: 'right', offset: [6, 0],
          className: selected ? `${styles.label} ${styles.labelSelected}` : styles.label,
        })
        .on('click', () => select(radar))
        .addTo(layerRef.current)
      if (open) {
        L.circleMarker(point, {
          radius: 13, color: PIN_RING, weight: 2, fill: false, interactive: false, dashArray: dashed ? '3 3' : null,
        }).addTo(layerRef.current)
      }
    }
    if (!fittedRef.current && radars.length > 0) {
      mapRef.current.fitBounds(radars.flatMap(radar => mapPoints(radar, method, snapshot.rows)), { padding: [30, 30], maxZoom: 9 })
      fittedRef.current = true
    }
  }, [radars, shown, selectedIid, select, method, snapshot, showFits])

  // Before the focus effect, so that the view kept is the one from before the editor zoomed in.
  useEffect(() => {
    if (!onPick) return undefined
    const map = mapRef.current
    const before = { center: map.getCenter(), zoom: map.getZoom() }
    const pick = event => onPick(event.latlng.lat, event.latlng.lng)
    map.on('click', pick)
    map.getContainer().style.cursor = 'crosshair'
    return () => {
      map.off('click', pick)
      map.getContainer().style.cursor = ''
      if (mapRef.current === map) map.setView(before.center, before.zoom)
    }
  }, [onPick])

  useEffect(() => {
    const points = fitRequest?.points ?? []
    if (points.length === 0) return
    mapRef.current.fitBounds(points, { padding: [30, 30], maxZoom: fitRequest.maxZoom ?? 9 })
  }, [fitRequest])

  useEffect(() => {
    if (focus) mapRef.current.setView([focus.lat, focus.lon], Math.max(mapRef.current.getZoom(), focus.zoom ?? 8))
  }, [focus])

  // Radar-tagged features as amber diamonds, other towers as white triangles, and
  // name-only matches as magenta rings labelled with the name. Radars are drawn last, on top.
  const picking = onPick != null
  useEffect(() => {
    osmLayerRef.current.clearLayers()
    for (const feature of [...(osmFeatures ?? [])].reverse()) {
      const size = OSM_MARKS[feature.kind].size
      const marker = L.marker([feature.lat, feature.lon], {
        icon: L.divIcon({ className: styles.osmMark, html: markSvg(feature.kind), iconSize: [size, size], iconAnchor: [size / 2, size / 2] }),
        keyboard: false,
        zIndexOffset: feature.kind === 'radar' ? 1000 : feature.kind === 'named' ? 500 : 0,
      })
      if (feature.kind === 'named') {
        L.tooltip({ permanent: true, direction: 'right', offset: [8, 0], className: `${styles.label} ${styles.osmNamedLabel}`, interactive: false })
          .setLatLng([feature.lat, feature.lon])
          .setContent(textTooltip([feature.lines[0]]))
          .addTo(osmLayerRef.current)
      }
      marker
        .bindTooltip(textTooltip([...feature.lines, picking ? 'Click to put the pin here' : 'OpenStreetMap']), { sticky: true })
        .on('click', event => {
          L.DomEvent.stopPropagation(event)
          pickRef.current?.(feature.lat, feature.lon)
        })
        .addTo(osmLayerRef.current)
    }
  }, [osmFeatures, picking])

  const draftLat = draft?.lat
  const draftLon = draft?.lon
  useEffect(() => {
    draftLayerRef.current.clearLayers()
    if (draftLat == null) return
    L.circleMarker([draftLat, draftLon], {
      radius: 9, color: DRAFT_COLOUR, weight: 2.5, fill: false, interactive: false,
    }).addTo(draftLayerRef.current)
    L.circleMarker([draftLat, draftLon], {
      radius: 1.5, color: DRAFT_COLOUR, weight: 2, fillColor: DRAFT_COLOUR, fillOpacity: 1, interactive: false,
    }).addTo(draftLayerRef.current)
    // Name whose pin it is, so a draft placed while another radar is shown is not mistaken for that one's.
    L.tooltip({ permanent: true, direction: 'right', offset: [10, 0], className: `${styles.label} ${styles.draftLabel}`, interactive: false })
      .setLatLng([draftLat, draftLon])
      .setContent(textTooltip([`New pin for ${draftLabel}`]))
      .addTo(draftLayerRef.current)
  }, [draftLat, draftLon, draftLabel])

  return <div ref={mapDivRef} className={styles.map} role="region" aria-label="Map of confirmed radars" />
}

// openRequest ({ id }, a new object each time) opens that radar as a click on its row would,
// and brings the panel into view: the overview's links use it.
export default function RadarListPanel({ selectedIid, onSelectIid, openRequest = null, receiverPosition = null }) {
  const { radars, copies, failed, reload } = useRadars()
  const [showCopies, setShowCopies] = useState(false)
  const [showSpreads, setShowSpreads] = useState(true)
  const [satellite, setSatellite] = useState(false)
  const [fitRequest, setFitRequest] = useState(null)
  const [focus, setFocus] = useState(null)
  const [editingId, setEditingId] = useState(null)
  const [pinText, setPinText] = useState('')
  const [detailId, setDetailId] = useUrlState('radar', null, wholeNumber)
  const [selectedMethod, setMethod] = useState(DEFAULT_METHOD)
  const [showFits, setShowFits] = useState(false)
  const [trails, setTrails] = useState(false)
  // The radars listed, and any copy open for a look or a pin: that one is drawn like the rest meanwhile.
  const known = radars && [...radars, ...(copies ?? []).filter(copy => copy.id != null && (copy.id === detailId || copy.id === editingId))]
  const method = editingId == null ? selectedMethod : DEFAULT_METHOD
  const shown = detailId == null ? null : known?.find(radar => radar.id === detailId)
  const snapshot = useMapPositions(method, trails && method !== DEFAULT_METHOD ? shown?.id : null)
  // The radar being pinned as it was when the editor opened: a poll that drops it from the list
  // must not lose the editor or its draft.
  const [editTarget, setEditTarget] = useState(null)
  const listed = editingId == null ? null : known?.find(radar => radar.id === editingId)
  const editing = editingId == null ? null : listed ?? editTarget
  const [saving, setSaving] = useState(false)
  const draft = editing ? parsePosition(pinText) : null
  const editingIdRef = useRef(null) // the editor open now, for a save that finishes late
  editingIdRef.current = editingId
  const dirtyRef = useRef(false)
  // A pin saved while the list could not be read back: which radar, until a read works.
  const [unshownPin, setUnshownPin] = useState(null)
  useEffect(() => setUnshownPin(null), [radars])
  const savingRef = useRef(false)
  savingRef.current = saving
  // Held, not ended, during a save: when picking ends the map goes back to its view from before the
  // editor opened, which would lose the spot if the save failed.
  const pick = useCallback((lat, lon) => {
    if (!savingRef.current) setPinText(formatPosition(lat, lon))
  }, [])
  const satelliteBeforeRef = useRef(null) // the tiles shown before the editor opened
  const viewRef = useRef(null)
  const [mapZoom, setMapZoom] = useState(null)
  const osm = useOsmTowers()
  const now = Date.now() / 1000

  // Until 15 Dec 2026 only a radar on a code with a live timing state of its own could be chosen.
  const selectOnMap = useCallback(radar => {
    onSelectIid(radar.iid, radar.id ?? null)
  }, [onSelectIid])

  const openOnMap = useCallback(radar => {
    if (radar.id != null) setDetailId(radar.id)
    selectOnMap(radar)
  }, [selectOnMap, setDetailId])

  const selectInList = radar => {
    const [lat, lon] = mapPoints(radar, method, snapshot.rows)[0]
    setFocus({ lat, lon })
    if (radar.id != null) setDetailId(radar.id)
    selectOnMap(radar)
  }

  const selectInListRef = useRef(selectInList)
  selectInListRef.current = selectInList
  const radarsRef = useRef(radars)
  radarsRef.current = radars
  useEffect(() => {
    if (!openRequest) return
    const radar = radarsRef.current?.find(item => item.id === openRequest.id)
    if (!radar) return
    selectInListRef.current(radar)
    glideTo(document.querySelector('[data-slot="radar-list"]'))
  }, [openRequest])

  // Opens the pin editor on satellite imagery. The map goes to the radar's pin, else its
  // fitted place, unless the radar is the selected one and the map is already zoomed in
  // (MIN_ZOOM, as for the tower search): the antenna may have been found there.
  const editPin = radar => {
    if (saving) return
    const at = radar.pin ?? radar
    if (editingId === radar.id) {
      // Already open: show it again, keeping whatever has been typed or picked.
      setFocus({ lat: at.lat, lon: at.lon, zoom: PIN_ZOOM })
      if (radar.id != null) setDetailId(radar.id)
      return
    }
    if (editingId != null && dirtyRef.current
      && !window.confirm(`Discard the unsaved pin for radar ${radarLabel(editing)}?`)) return
    dirtyRef.current = false
    if (editingId == null) satelliteBeforeRef.current = satellite
    setEditingId(radar.id)
    setEditTarget(radar)
    setPinText(radar.pin ? `${radar.pin.lat}, ${radar.pin.lon}` : '')
    setSatellite(true)
    if (radar.id !== detailId || mapZoom == null || mapZoom < MIN_ZOOM) setFocus({ lat: at.lat, lon: at.lon, zoom: PIN_ZOOM })
    if (radar.id != null) setDetailId(radar.id)
    selectOnMap(radar)
  }

  // Saved or cancelled: back to the map as it was before. Only the editor for id
  // closes: a save that finishes after another editor was opened leaves that one be.
  const closeEditor = id => {
    if (editingIdRef.current !== id) return
    setEditingId(null)
    setEditTarget(null)
    if (satelliteBeforeRef.current != null) setSatellite(satelliteBeforeRef.current)
    satelliteBeforeRef.current = null
  }

  return (
    <section className={pageStyles.card} data-panel="radar-list">
      <div className={pageStyles.cardHeader}>
        <div>
          <div className={pageStyles.cardTitle}>Radars</div>
          <div className={pageStyles.sectionLead}>
            Every radar found, including several sharing one code. Places come from the site fit. Each radar has
            its own sync. A manual pin sets the timing reference until edited or removed.
            Fits that disagree are flagged for review.
            Click a radar for its fits against its pin. On the default map, the selected code's radars are orange and the radar open below has a white ring; a tentative radar shows, dashed, only while it is open.
          </div>
        </div>
        {radars && <span className={pageStyles.cardSub}>{countRadars(radars)}{copies?.length > 0 && (
          <button type="button" className={styles.pinButton} aria-expanded={showCopies} onClick={() => setShowCopies(open => !open)}>
            {countCopies(copies)}
          </button>
        )}</span>}
      </div>
      {showCopies && copies?.length > 0 && (
        <div className={styles.copies} role="region" aria-label="Hidden copies">
          <p>
            Damaged replies of a radar one code bit away, not radars of their own.
            If one is a real radar, pin it: a pinned radar is never taken for a copy.
          </p>
          <ul>
            {copies.map(copy => (
              <li key={copy.id}>
                {radarLabel(copy)} copies {radarLabel(copy.ghost_of)} · {copy.fits} fits · placed at {copy.lat.toFixed(3)}, {copy.lon.toFixed(3)}
                <button
                  type="button"
                  className={styles.pinButton}
                  disabled={saving}
                  aria-label={`Set the pin of radar ${radarLabel(copy)}`}
                  onClick={() => editPin(copy)}
                >
                  Set pin
                </button>
              </li>
            ))}
          </ul>
        </div>
      )}
      {failed && <div className={styles.error} role="status">The list of radars could not be loaded. Trying again every 10 seconds.</div>}
      {unshownPin && (
        <div className={styles.error} role="status">
          The pin for radar {unshownPin} was saved, but the list could not be read back, so the map and table may still show the old pin.
        </div>
      )}
      {radars == null ? (
        !failed && <div className={pageStyles.empty}>Loading…</div>
      ) : radars.length === 0 ? (
        <div className={pageStyles.empty}>No radars yet. The first usually appear within an hour or two, if the site fit is switched on.</div>
      ) : (
        <>
          <div className={styles.mapControls}>
            <label title="Where about 9 in 10 of each radar's recent fits land; amber where its pin is outside. Not a confidence region">
              <input type="checkbox" checked={showSpreads} onChange={event => setShowSpreads(event.target.checked)} /> Fit spreads
            </label>
            <label title="Satellite imagery from Esri World Imagery">
              <input type="checkbox" checked={satellite} onChange={event => setSatellite(event.target.checked)} /> Satellite
            </label>
            <button
              type="button"
              className={pageStyles.actionButton}
              disabled={mapZoom == null || mapZoom < MIN_ZOOM || osm.status === 'loading'}
              onClick={() => osm.search(viewRef.current())}
              title={mapZoom != null && mapZoom < MIN_ZOOM
                ? 'Zoom in further to search OpenStreetMap'
                : 'Search OpenStreetMap in this view for towers, domes and anything tagged or named as a radar'}
            >
              Find towers here
            </button>
            {osm.status !== 'idle' && (
              <>
                <span
                  className={osm.status === 'error' ? styles.osmError : styles.osmText}
                  role="status"
                  title={osm.status === 'done' ? 'Shown until the next search, Clear or a page reload; not saved' : undefined}
                >
                  {osm.status === 'done' && osm.features.length > 0 && <OsmKey counts={countFeatures(osm.features)} />}
                  {osm.text}
                </span>
                <button type="button" className={pageStyles.actionButton} onClick={osm.clear}>Clear</button>
              </>
            )}
            {(() => {
              // Confirmed radars only: tentative ones are not drawn unless open.
              const confirmed = radars.filter(radar => radar.confirmed)
              const onCode = confirmed.filter(radar => radar.iid === selectedIid)
              const fit = list => setFitRequest(previous => ({ points: list.flatMap(radar => mapPoints(radar, method, snapshot.rows)), n: (previous?.n ?? 0) + 1 }))
              return (
                <>
                  <button
                    type="button"
                    className={pageStyles.actionButton}
                    disabled={onCode.length === 0}
                    onClick={() => fit(onCode)}
                    title={selectedIid == null ? 'Select a code to show its radars' : onCode.length === 0 ? `Code ${codeName(selectedIid)} has no confirmed radar` : `Zoom to the ${onCode.length} confirmed radar${onCode.length === 1 ? '' : 's'} on code ${codeName(selectedIid)}`}
                  >
                    {selectedIid == null ? 'Fit to code' : `Fit to ${codeName(selectedIid)}`}
                  </button>
                  <button
                    type="button"
                    className={pageStyles.actionButton}
                    disabled={confirmed.length === 0}
                    onClick={() => fit(confirmed)}
                    title={confirmed.length === 0 ? 'No confirmed radar yet: tentative ones have no settled place to show' : `Zoom out to ${confirmed.length === 1 ? 'the one confirmed radar' : `all ${confirmed.length} confirmed radars`}; tentative ones are not included`}
                  >
                    Show confirmed radars
                  </button>
                </>
              )
            })()}
            <button
              type="button"
              className={pageStyles.actionButton}
              onClick={() => downloadKml(radars)}
              title="Every confirmed radar's fit spread, fitted place, pin and fits, for Google Earth. Radars with the pin outside their spread come first"
            >
              Download KML
            </button>
          </div>
          {editing && (
            <PinEditor
              key={`pin-${editingId}`}
              radar={editing}
              position={pinText}
              setPosition={setPinText}
              onSaved={async () => {
                if (!await reload()) setUnshownPin(radarLabel(editing))
              }}
              onClose={() => closeEditor(editing.id)}
              dirtyRef={dirtyRef}
              onBusy={setSaving}
              missing={!listed}
              viewing={detailId != null && detailId !== editingId ? radarLabel(known.find(radar => radar.id === detailId) ?? {}) : null}
            />
          )}
          {!editing && (
            <PositionControls
              method={method} setMethod={setMethod} snapshot={snapshot} shown={shown} radars={radars}
              showFits={showFits} setShowFits={setShowFits} trails={trails} setTrails={setTrails}
              zoom={points => setFitRequest({ points, maxZoom: 17 })}
            />
          )}
          <RadarMap
            method={method}
            snapshot={snapshot}
            showFits={showFits}
            radars={known.filter(radar => radar.confirmed)}
            shown={shown}
            selectedIid={selectedIid}
            focus={focus}
            onSelect={openOnMap}
            showSpreads={showSpreads}
            satellite={satellite}
            onPick={editing ? pick : null}
            draft={draft}
            draftLabel={editing ? radarLabel(editing) : null}
            editingId={editingId}
            osmFeatures={osm.features}
            viewRef={viewRef}
            onZoom={setMapZoom}
            receiver={receiverPosition}
            fitRequest={fitRequest}
          />
          {detailId != null && known.some(radar => radar.id === detailId) && (
            <RadarDetail
              key={`detail-${detailId}`}
              radarId={detailId}
              refreshKey={radars}
              from={(() => {
                const radar = known.find(item => item.id === detailId)
                return radar ? fromReceiver(receiverPosition, radar.place?.lat ?? radar.lat, radar.place?.lon ?? radar.lon) : null
              })()}
              onClose={() => setDetailId(null)}
              onEditPin={editingId === detailId || saving ? null : () => {
                const radar = known.find(item => item.id === detailId)
                if (radar) editPin(radar)
              }}
            />
          )}
          <div className={pageStyles.tableWrap}>
            <table className={pageStyles.table}>
              <thead>
                <tr>
                  <th title="Code, then the radar's own number on that code">Radar</th>
                  <th>State</th>
                  <th>Period</th>
                  <th title="This radar's own sync">Sync</th>
                  <th title="The centre of all its fits, each weighted by how well it resolves the place. A radar with too few recorded fits shows the median of its recent ones. A manual pin stays authoritative even if the fits disagree">Fitted place</th>
                  <th title="Half of the recent fits lie within this distance of their own median">Spread</th>
                  <th>Fits</th>
                  <th title="When this radar last had a usable site fit. Whether it is being heard now shows in Sync">Last fit</th>
                  <th>Pin</th>
                  <th title="Other codes with a radar of the same period and place">Also on</th>
                </tr>
              </thead>
              <tbody>
                {radars.map(radar => {
                  const pin = describePin(radar)
                  const sync = describeSync(radar)
                  const stateColour = radar.confirmed ? '#3fb950' : '#8b949e'
                  return (
                    <tr
                      key={`${radar.iid}:${radar.first_seen}`}
                      className={radar.id != null && radar.id === detailId ? pageStyles.rowSelected : pageStyles.row}
                      onClick={() => selectInList(radar)}
                      tabIndex={0}
                      aria-current={radar.id != null && radar.id === detailId ? 'true' : undefined}
                      onKeyDown={event => {
                        // Enter or Space on the row itself; its pin button and map link keep their own keys.
                        if (event.target !== event.currentTarget || (event.key !== 'Enter' && event.key !== ' ')) return
                        event.preventDefault()
                        selectInList(radar)
                      }}
                    >
                      <td className={pageStyles.monoCell}>{radarLabel(radar)}</td>
                      <td>
                        <span
                          className={pageStyles.statusBadge}
                          style={{ background: `${stateColour}22`, color: stateColour, borderColor: `${stateColour}55` }}
                        >
                          {radar.confirmed ? 'Confirmed' : 'Tentative'}
                        </span>
                      </td>
                      <td className={pageStyles.monoCell}>{radar.period_s.toFixed(3)}s</td>
                      <td style={{ color: PIN_COLOURS[sync.tone] }} title={sync.title}>
                        {sync.text}
                        {sync.reason && <small className={styles.syncReason}>{sync.reason}</small>}
                      </td>
                      <td className={pageStyles.monoCell}>
                        <a
                          className={styles.place}
                          href={`https://www.google.com/maps?q=${radar.lat},${radar.lon}&t=k`}
                          target="_blank"
                          rel="noopener noreferrer"
                          title="Open in Google Maps satellite view"
                          onClick={event => event.stopPropagation()}
                        >
                          {radar.lat.toFixed(3)}, {radar.lon.toFixed(3)} ↗
                        </a>
                      </td>
                      <td className={pageStyles.monoCell}>{formatKm(radar.spread_km)}</td>
                      <td className={pageStyles.monoCell}>{radar.fits}</td>
                      <td title={new Date(radar.last_seen * 1000).toLocaleString()}>{formatAgo(radar.last_seen, now)}</td>
                      <td style={{ color: PIN_COLOURS[pin.tone] }}>
                        {pin.note && <span className={styles.pinNote} title={pin.note}>{pin.note}</span>}
                        {pin.note ? ` · ${pin.measure}` : pin.measure}
                        <button
                          type="button"
                          className={styles.pinButton}
                          disabled={radar.id == null || saving}
                          title={radar.id == null ? 'New radar: it can be pinned within a minute' : saving ? 'A pin is being saved' : undefined}
                          aria-label={`${radar.pin ? 'Edit' : 'Set'} the pin of radar ${radarLabel(radar)}`}
                          onClick={event => {
                            event.stopPropagation()
                            editPin(radar)
                          }}
                        >
                          {radar.pin ? 'Edit' : 'Set pin'}
                        </button>
                      </td>
                      <td className={pageStyles.monoCell}>
                        {radar.also_on.join(', ') || '—'}
                      </td>
                    </tr>
                  )
                })}
              </tbody>
            </table>
          </div>
        </>
      )}
    </section>
  )
}
