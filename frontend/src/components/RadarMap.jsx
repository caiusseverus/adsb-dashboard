import { useCallback, useEffect, useRef } from 'react'
import L from 'leaflet'
import 'leaflet/dist/leaflet.css'
import { darkTiles, satelliteTiles } from '../utils/mapTiles'
import { drawChanged } from '../utils/mapLayers'
import { radarSpread, spreadTooltipLines, textTooltip } from '../utils/radarEllipses'
import { formatKm, kmToNm } from '../utils/format'
import { OSM_MARKS, markSvg } from '../utils/osmTowers'
import { fromReceiver, radarLabel } from '../utils/radarList'
import styles from './RadarListPanel.module.css'
import { closeMap } from '../utils/closeMap'
import { DRAFT, RADAR_OPEN } from '../utils/theme'

// Leaflet's scale in nautical miles, or in metres when it would be under a kilometre.
const NauticalScale = L.Control.Scale.extend({
  _updateMetric(maxMeters) {
    if (maxMeters < 1000) return L.Control.Scale.prototype._updateMetric.call(this, maxMeters)
    const most = kmToNm(maxMeters / 1000)
    const nm = most < 1 ? 0.5 : this._getRoundNum(most)
    this._updateScale(this._mScale, `${nm} nm`, nm / most)
  },
})

const MODE_AC_COLOUR = '#50dcde'
const RADAR_COLOUR = '#bc8cff'
const OPEN_COLOUR = RADAR_OPEN
const OUTSIDE_COLOUR = '#d29922'
const DRAFT_COLOUR = DRAFT
const PULSE_COLOUR = '#7ee787'
const RECEIVER_COLOUR = '#1f6feb'
const PIN_RING = '#ffffff'

// Where a radar's pulse timing puts it, and how far off that may be. Clicks go through to the map, to place a pin there.
function drawPulsePlace(layer, { lat, lon, error_km: errorKm }) {
  L.circle([lat, lon], { radius: errorKm * 1000, color: PULSE_COLOUR, weight: 1.5, dashArray: '5 5', fill: false, interactive: false }).addTo(layer)
  L.circleMarker([lat, lon], { radius: 5, color: PULSE_COLOUR, weight: 2, fillColor: PULSE_COLOUR, fillOpacity: 0.5, interactive: false })
    .bindTooltip(`Pulse timing, good to ${formatKm(errorKm)}`, { permanent: true, direction: 'left', offset: [-6, 0], className: `${styles.label} ${styles.pulseLabel}` })
    .addTo(layer)
}

function drawSpread(layer, radar, { showSpreads, editing, receiver, select }) {
  // Where it is taken to stand, if not where its fits put it.
  if (radar.pin || radar.pulse?.used) {
    L.circleMarker(radar.pin ? [radar.pin.lat, radar.pin.lon] : radar.pulse.used, {
      radius: 3, color: PIN_RING, weight: 1.5, fill: false, interactive: false,
    }).addTo(layer)
  }
  if (editing && radar.pulse) drawPulsePlace(layer, radar.pulse)
  if (!showSpreads && !editing) return
  const spread = radarSpread(radar)
  if (editing) {
    for (const fit of spread?.fits ?? []) {
      L.circleMarker([fit.lat, fit.lon], {
        radius: 3, color: RADAR_COLOUR, weight: 1, fillColor: RADAR_COLOUR, fillOpacity: 0.8, interactive: false,
      }).addTo(layer)
    }
  }
  if (!spread?.ellipse) return
  const outside = spread.pin && !spread.pin.inside
  const colour = outside ? OUTSIDE_COLOUR : RADAR_COLOUR
  const place = radar.place ?? radar
  L.polygon(spread.outline.map(p => [p.lat, p.lon]), {
    color: colour, weight: outside ? 2.5 : 1.5, opacity: 0.9, fillColor: colour, fillOpacity: 0.08,
  })
    .bindTooltip(textTooltip(spreadTooltipLines(radar, spread, fromReceiver(receiver, place.lat, place.lon))), { sticky: true })
    .on('click', () => select(radar))
    .addTo(layer)
}

function drawRadar(layer, radar, { open, select }) {
  const point = [radar.lat, radar.lon]
  const colour = open ? OPEN_COLOUR : RADAR_COLOUR
  const dashed = !radar.confirmed
  L.circleMarker(point, {
    radius: open ? 8 : 6, color: colour, weight: 2, fillColor: colour, fillOpacity: dashed ? 0.1 : 0.35,
    dashArray: dashed ? '3 3' : null,
  })
    .bindTooltip(radarLabel(radar) + (dashed ? ' (possible)' : ''), {
      permanent: true, direction: 'right', offset: [6, 0],
      className: open ? `${styles.label} ${styles.labelSelected}` : styles.label,
    })
    .on('click', () => select(radar))
    .addTo(layer)
  if (open) {
    L.circleMarker(point, {
      radius: 13, color: PIN_RING, weight: 2, fill: false, interactive: false, dashArray: dashed ? '3 3' : null,
    }).addTo(layer)
  }
}

// pulse: whether a radar's pulse place is drawn, as it is while that radar is pinned.
export function MapLegend({ pulse, modeAc, modeS = true }) {
  return (
    <div className={styles.mapLegend}>
      {modeAc && <span><i style={{ border: `2px solid ${MODE_AC_COLOUR}` }} /> Mode A/C site</span>}
      {modeS && <>
        <span><i style={{ background: RADAR_COLOUR }} /> {modeAc ? 'Mode S' : 'Radar'}</span>
        <span><i style={{ background: OPEN_COLOUR, outline: `2px solid ${PIN_RING}` }} /> Open radar</span>
        <span><i style={{ border: `1.5px solid ${PIN_RING}` }} /> Pin</span>
        {pulse && <span><i style={{ border: `1.5px dashed ${PULSE_COLOUR}` }} /> Pulse timing</span>}
        <span><i style={{ border: `2px solid ${OUTSIDE_COLOUR}` }} /> Pin outside the uncertainty area</span>
      </>}
      <span><i style={{ background: RECEIVER_COLOUR, border: `1.5px solid ${PIN_RING}` }} /> Receiver</span>
    </div>
  )
}

// While a pin is being placed (onPick set), a click anywhere on the map picks
// that place instead of selecting a radar, draft marks the pin so far, and the
// radar being pinned (editingId) shows its fits and its spread even with spreads
// off. Leaving returns the map to where it was.
// osmFeatures are the towers found in OpenStreetMap; while a pin is placed a
// click on one puts the pin on it. viewRef is given the map's bounds and zoom,
// and onZoom is told each new zoom.
// The open radar (shown) has its own colour, and a white ring. A possible radar is dashed, since its place
// rests on one or two fits. One not among radars is drawn only while it is open.
// receiver (a position, or null) adds each radar's distance and bearing to its spread's tooltip.
// fitRequest ({ points, n }) moves the view to take in the given points; n changes each time.
export default function RadarMap({ radars, modeAc, onModeAc, shown, focus, onSelect, showSpreads, satellite, onPick, draft, draftLabel, editingId, osmFeatures, viewRef, onZoom, receiver, fitRequest }) {
  const mapRef = useRef(null)
  const layerRef = useRef(null)
  const drawnRef = useRef(new Map())
  const spreadLayerRef = useRef(null)
  const drawnSpreadsRef = useRef(new Map())
  const receiverRef = useRef(receiver)
  receiverRef.current = receiver
  const draftLayerRef = useRef(null)
  const osmLayerRef = useRef(null)
  const pickRef = useRef(onPick)
  pickRef.current = onPick
  const tilesRef = useRef(null)
  const fittedRef = useRef(false)
  const resizeRef = useRef(null)
  const pickingRef = useRef(false)
  pickingRef.current = onPick != null
  const select = useCallback(radar => {
    if (!pickingRef.current) onSelect(radar)
  }, [onSelect])

  const mapDivRef = useCallback(node => {
    if (node) {
      const at = receiverRef.current
      const map = at ? L.map(node, { center: [at.lat, at.lon], zoom: 7 }) : L.map(node, { center: [30, 0], zoom: 2 })
      new NauticalScale({ imperial: false, position: 'bottomleft' }).addTo(map)
      spreadLayerRef.current = L.layerGroup().addTo(map)
      layerRef.current = L.layerGroup().addTo(map)
      osmLayerRef.current = L.layerGroup().addTo(map)
      draftLayerRef.current = L.layerGroup().addTo(map)
      mapRef.current = map
      // The radar panel takes room from the map when it opens.
      resizeRef.current = new ResizeObserver(() => map.invalidateSize({ pan: false }))
      resizeRef.current.observe(node)
      map.on('zoomend', () => onZoom?.(map.getZoom()))
      onZoom?.(map.getZoom())
      if (viewRef) {
        viewRef.current = () => {
          const bounds = map.getBounds()
          return { zoom: map.getZoom(), south: bounds.getSouth(), west: bounds.getWest(), north: bounds.getNorth(), east: bounds.getEast() }
        }
      }
    } else {
      resizeRef.current?.disconnect()
      if (mapRef.current) closeMap(mapRef.current)
      drawnRef.current.clear()
      drawnSpreadsRef.current.clear()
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

  // Until there is a radar to show, the map is about the receiver.
  useEffect(() => {
    if (!receiver) return undefined
    const marker = L.circleMarker([receiver.lat, receiver.lon], { radius: 6, color: '#ffffff', weight: 2, fillColor: RECEIVER_COLOUR, fillOpacity: 1 })
      .bindTooltip('Receiver').addTo(mapRef.current)
    if (!fittedRef.current) mapRef.current.setView([receiver.lat, receiver.lon], 7)
    return () => { marker.remove() }
  }, [receiver])

  // Where 9 in 10 of each radar's recent fits land; amber where its pin is outside.
  // Every pin is a white ring; the radar being pinned also shows each of its fits.
  useEffect(() => {
    drawChanged(spreadLayerRef.current, drawnSpreadsRef.current, radars.map(radar => {
      const editing = radar.id != null && radar.id === editingId
      return {
        key: radar.id ?? `${radar.iid}:${radar.first_seen}`,
        sign: [radar.number, radar.lat, radar.lon, radar.place, radar.pin, radar.pulse, radar.fit_offsets_km, showSpreads, editing, receiver],
        draw: layer => drawSpread(layer, radar, { showSpreads, editing, receiver, select }),
      }
    }), () => L.layerGroup())
  }, [radars, select, showSpreads, editingId, receiver])

  useEffect(() => {
    const tentative = shown && !shown.confirmed && shown.lat != null && !radars.some(radar => radar.id === shown.id) ? [shown] : []
    drawChanged(layerRef.current, drawnRef.current, [...radars, ...tentative].map(radar => {
      const open = shown != null && radar.id === shown.id
      return {
        key: radar.id ?? `${radar.iid}:${radar.first_seen}`,
        sign: [radar.number, radar.confirmed, radar.lat, radar.lon, open],
        draw: layer => drawRadar(layer, radar, { open, select }),
      }
    }), () => L.layerGroup())
    if (!fittedRef.current && radars.length > 0) {
      mapRef.current.fitBounds(radars.map(radar => [radar.lat, radar.lon]), { padding: [30, 30], maxZoom: 9 })
      fittedRef.current = true
    }
  }, [radars, shown, select])

  // A separate layer keeps candidates out of the Mode S beam, fit and selection logic.
  useEffect(() => {
    if (!modeAc?.length) return
    const layer = L.layerGroup().addTo(mapRef.current)
    for (const { id, place, pin } of modeAc) {
      L.circleMarker([place.lat, place.lon], {
        radius: 10, color: MODE_AC_COLOUR, weight: 2, fill: false, dashArray: pin ? null : '4 3',
      }).bindTooltip(textTooltip([id]), {
        permanent: true, direction: 'left', offset: [-10, 0], interactive: true,
        className: `${styles.label} ${styles.modeAcLabel}`,
      }).on('click', () => {
        if (!pickingRef.current) onModeAc(id)
      }).addTo(layer)
    }
    if (!fittedRef.current) {
      mapRef.current.fitBounds(modeAc.map(({ place }) => [place.lat, place.lon]), { padding: [30, 30], maxZoom: 9 })
      fittedRef.current = true
    }
    return () => { layer.remove() }
  }, [modeAc, onModeAc])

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
    mapRef.current.fitBounds(points, { padding: [30, 30], maxZoom: 9 })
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

  return <div ref={mapDivRef} className={styles.map} role="region" aria-label={modeAc?.length ? "Map of radar sites" : "Map of confirmed radars"} />
}
