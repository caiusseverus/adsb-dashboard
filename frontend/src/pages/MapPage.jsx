import { useEffect, useRef, useState, useMemo } from 'react'
import L from 'leaflet'
import 'leaflet/dist/leaflet.css'
import { closeMap } from '../utils/closeMap'
import MapBeams from '../components/MapBeams'
import MapFloor from '../components/MapFloor'
import { SIGHT_ALTITUDES_FT } from '../utils/mapBeams'
import { maplibreGL } from '@maplibre/maplibre-gl-leaflet'
import 'maplibre-gl/dist/maplibre-gl.css'
import { darkTiles, streetTiles } from '../utils/mapTiles'
import { useLiveTracks } from '../hooks/useLiveTracks'
import { TYPE_GROUPS, TYPE_GROUP_OTHER_COLOR, typeGroupColor, buildNameColorMap } from '../utils/typeGroups'
import { CATEGORIES, categoryOf, isMlatPosition } from '../utils/category'
import { BG, MLAT, NEUTRAL, SELECT } from '../utils/theme'
import { TRAFFIC_CHOICES, acasThreats, filters, passesChoice, searchMatcher } from '../utils/liveFilters'
import { haversineNm } from '../utils/geo'
import { MAX_TRAIL_IMPLIED_SPEED_KT } from '../utils/coverageReplay'
import styles from './MapPage.module.css'
import { useUrlState } from '../hooks/useUrlState'
import { usePreferences } from '../hooks/usePreference'
import { formatOperator } from '../utils/formatOperator'

// ── Altitude colour gradient — matches polar/coverage charts ──────────────
const ALT_STOPS = [
  [0.00, [0x3f, 0xb9, 0x50]],  // #3fb950 green  (low)
  [0.33, [0xd2, 0x99, 0x22]],  // #d29922 gold   (mid)
  [0.67, [0x38, 0x8b, 0xfd]],  // #388bfd blue   (high)
  [1.00, [0xbc, 0x8c, 0xff]],  // #bc8cff purple (very high)
]
const ALT_MAX = 45000

function altColor(alt_ft) {
  if (!Number.isFinite(alt_ft)) return NEUTRAL
  const t = Math.min(1, Math.max(0, alt_ft / ALT_MAX))
  for (let i = 1; i < ALT_STOPS.length; i++) {
    const [t0, c0] = ALT_STOPS[i - 1]
    const [t1, c1] = ALT_STOPS[i]
    if (t <= t1) {
      const f = (t - t0) / (t1 - t0)
      const r = Math.round(c0[0] + f * (c1[0] - c0[0]))
      const g = Math.round(c0[1] + f * (c1[1] - c0[1]))
      const b = Math.round(c0[2] + f * (c1[2] - c0[2]))
      return `#${r.toString(16).padStart(2,'0')}${g.toString(16).padStart(2,'0')}${b.toString(16).padStart(2,'0')}`
    }
  }
  return '#bc8cff'
}

// The server bounds each track at 360 points. Keep every turn and only
// draw links between consecutive, plausible fixes.
function updateTrailSegments(map, segments, points, selected, cutoff) {
  const next = new Map()
  for (let index = 1; index < points.length; index++) {
    const start = points[index - 1]
    const end = points[index]
    const seconds = end.ts - start.ts
    if (start.ts < cutoff || !(seconds > 0 && seconds <= 60)) continue
    const existing = segments.get(end)
    if (existing?.start === start) {
      next.set(end, existing)
    } else {
      const distance = haversineNm(start.lat, start.lon, end.lat, end.lon)
      if (!Number.isFinite(distance) || distance > seconds * MAX_TRAIL_IMPLIED_SPEED_KT / 3600 + 1) continue
      existing?.layer.remove()
      const layer = L.polyline([[start.lat, start.lon], [end.lat, end.lon]], {
        interactive: false, color: altColor(end.altitude_ft),
        weight: selected ? 2.5 : 1.5,
        opacity: selected ? 0.85 : 0.55,
        lineCap: 'round', lineJoin: 'round', smoothFactor: 1,
      }).addTo(map)
      next.set(end, { start, layer })
    }
  }
  for (const [end, { layer }] of segments) {
    if (!next.has(end)) layer.remove()
  }
  return next
}

// ── Aircraft marker icon ──────────────────────────────────────────────────
// Cache keyed by "<color>-<roundedHeading|circle>-<srcType>-<open>" — heading quantised
// to 5° so we create at most ~72 icons per colour rather than one per frame.
// srcType: '' (ADS-B), 'mlat', or 'est' — adds a subtle ring for non-ADS-B sources.
const _iconCache = new Map()
const SRC_RING = { mlat: MLAT, est: NEUTRAL }
function makeIcon(color, heading, srcType = '', selected = false) {
  const headingKey = heading != null ? Math.round(heading / 5) * 5 : 'circle'
  const cacheKey = `${color}-${headingKey}-${srcType}-${selected}`
  if (_iconCache.has(cacheKey)) return _iconCache.get(cacheKey)

  const hasHeading = headingKey !== 'circle'
  const ringColor  = SRC_RING[srcType]
  // Ring is rendered as a slightly larger circle behind the marker SVG
  const ringHtml   = ringColor
    ? `<svg viewBox="-7 -7 14 14" width="14" height="14" style="display:block;position:absolute;top:${hasHeading ? '-3' : '-2'}px;left:${hasHeading ? '0' : '-2'}px">
         <circle cx="0" cy="0" r="6" fill="none" stroke="${ringColor}" stroke-width="1.5" opacity="0.85"/>
       </svg>`
    : ''
  const markerHtml = hasHeading
    ? `<svg viewBox="-7 -9 14 18" width="14" height="18" style="display:block;transform:rotate(${headingKey}deg)">
         <path d="M0,-8 L5,7 L0,3 L-5,7 Z" fill="${color}" stroke="${BG}" stroke-width="1" stroke-linejoin="round"/>
       </svg>`
    : `<svg viewBox="-5 -5 10 10" width="10" height="10" style="display:block">
         <circle cx="0" cy="0" r="4" fill="${color}" stroke="${BG}" stroke-width="1"/>
       </svg>`
  // The open aircraft has a cyan ring with a dark edge, so that it shows on any map.
  const openHtml = selected
    ? `<svg viewBox="-13 -13 26 26" width="26" height="26" style="display:block;position:absolute;top:${hasHeading ? '-4' : '-8'}px;left:${hasHeading ? '-6' : '-8'}px">
         <circle r="10.5" fill="none" stroke="${BG}" stroke-width="4"/><circle r="10.5" fill="none" stroke="${SELECT}" stroke-width="2"/>
       </svg>`
    : ''
  const html = ringHtml || openHtml
    ? `<div style="position:relative;display:inline-block">${openHtml}${ringHtml}${markerHtml}</div>`
    : markerHtml
  const icon = L.divIcon({
    html,
    className: '',
    iconSize:   hasHeading ? [14, 18] : [10, 10],
    iconAnchor: hasHeading ? [7, 9]   : [5, 5],
  })
  _iconCache.set(cacheKey, icon)
  return icon
}

// Receiver crosshair icon
const RECEIVER_ICON = L.divIcon({
  html: `<svg viewBox="-8 -8 16 16" width="16" height="16" style="display:block">
           <circle cx="0" cy="0" r="5" fill="none" stroke="#388bfd" stroke-width="2"/>
           <circle cx="0" cy="0" r="1.5" fill="#388bfd"/>
           <line x1="0" y1="-8" x2="0" y2="-6" stroke="#388bfd" stroke-width="1.5"/>
           <line x1="0" y1="6"  x2="0" y2="8"  stroke="#388bfd" stroke-width="1.5"/>
           <line x1="-8" y1="0" x2="-6" y2="0" stroke="#388bfd" stroke-width="1.5"/>
           <line x1="6"  y1="0" x2="8"  y2="0" stroke="#388bfd" stroke-width="1.5"/>
         </svg>`,
  className: '',
  iconSize: [16, 16],
  iconAnchor: [8, 8],
})

const COLOR_MODES = [
  { value: 'altitude', label: 'Altitude' },
  { value: 'type',     label: 'Type' },
  { value: 'operator', label: 'Operator' },
  { value: 'country',  label: 'Country' },
  { value: 'tags',     label: 'Category' },
]

// Distinct colours for per-source MLAT dots — consistent by source name hash
const MLAT_SRC_PALETTE = ['#ff7b00', '#00d4ff', '#ff00cc', '#aaff00', '#ff3366', '#00ffaa', '#ffcc00', '#cc99ff']
function mlatSrcColor(src) {
  let h = 0
  for (const c of src) h = (h * 31 + c.charCodeAt(0)) & 0xffff
  return MLAT_SRC_PALETTE[h % MLAT_SRC_PALETTE.length]
}

// Residual thresholds → colour
function residualColor(nm) {
  if (nm < 0.3) return '#3fb950'   // good
  if (nm < 1.0) return '#e3b341'   // marginal
  return '#f85149'                  // poor
}

const TRAIL_MINUTES = [1, 5, 10, 15, 30]
const PREFS_KEY = 'map.preferences.v1'

function escapeHtml(value) {
  return String(value).replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;')
}

// Every ADS-B aircraft sends its speed and track over the ground. Airspeed and heading come only
// where a radar asks for them.
function groundSpeed({ gs, airspeed_kts: air }) {
  const speed = gs ?? air
  return speed == null ? null : `${Math.round(speed)} kt`
}

// Build two-line HTML label for permanent tooltip
function makeLabelContent(ac) {
  const id = ac.registration || ac.icao.toUpperCase()
  const row1 = [ac.callsign, id, ac.type_code].filter(Boolean).join(' ')
  const row2 = [
    groundSpeed(ac),
    ac.altitude != null ? `${ac.altitude.toLocaleString()} ft` : null,
  ].filter(Boolean).join(' · ')
  return row2
    ? `<span>${escapeHtml(row1)}</span><br><span class="ac-label-sub">${escapeHtml(row2)}</span>`
    : `<span>${escapeHtml(row1)}</span>`
}


// `children` is the aircraft panel, drawn beside the map. `old` fades aircraft that are no longer updated.
export default function MapPage({ snapshot, onSelectIcao, receiverPos, selectedIcao, onReplay, old, children }) {
  const mapRef            = useRef(null)
  const [beamMap, setBeamMap] = useState(null)   // the map, once it is there for the beams to draw on
  const mountRef          = useRef(null)
  const markersRef        = useRef(new Map())   // icao → L.Marker
  const hiresTrailsRef    = useRef(new Map())
  const labelsRef         = useRef(new Map())   // icao → last label string (for dirty-check)
  const fittedRef         = useRef(false)
  const initCenteredRef   = useRef(false)  // true if map was init'd at receiver pos
  const receiverMarkerRef = useRef(null)
  const residualLayerRef  = useRef([])          // L.CircleMarker[] for residual overlay
  const residualTimerRef  = useRef(null)
  // MLAT source dots: accumulated per aircraft until it leaves sight
  const mlatDotsRef       = useRef(new Map())   // icao → Map<source, L.CircleMarker[]>
  const mlatSeenRef       = useRef(new Map())   // icao → Map<source, Set<"lat,lon">>
  const mlatPollRef       = useRef(null)
  const [prefs, setPrefs] = usePreferences(PREFS_KEY)
  const colorMode = COLOR_MODES.some(m => m.value === prefs.colorMode) ? prefs.colorMode : 'altitude'
  const [showResiduals, setShowResiduals] = useUrlState('residuals', false)
  const [showMlatSources, setShowMlatSources] = useUrlState('sources', false)
  const [overlayFailed, setOverlayFailed] = useState({})   // by overlay: whether its latest read failed
  const [hasMlat, setHasMlat] = useState(false)
  // Once MLAT has been heard its controls stay, so that they do not come and go.
  if (!hasMlat && snapshot?.aircraft?.some(isMlatPosition)) setHasMlat(true)
  const showTrails = prefs.showTrails === true
  const showLabels = prefs.showLabels === true
  const showBeams = prefs.showBeams === true
  const [terrainOff, setTerrainOff] = useState(false)
  const beamAltFt = !terrainOff && SIGHT_ALTITUDES_FT.includes(prefs.beamAltFt) ? prefs.beamAltFt : null
  const showFloor = prefs.showFloor === true && !terrainOff && !!receiverPos
  const trailMinutes = TRAIL_MINUTES.includes(prefs.trailMinutes) ? prefs.trailMinutes : 30
  const [query, setQuery] = useUrlState('q', '')
  const [filter, setFilter] = useUrlState('filter', 'all', TRAFFIC_CHOICES)
  const tracks = useLiveTracks(showTrails ? '' : selectedIcao ?? null)

  useEffect(() => {
    const stop = new AbortController()
    fetch('/api/status', { signal: stop.signal })
      .then(r => r.ok ? r.json() : null)
      .then(d => { if (d?.config) setTerrainOff(d.config.terrain_enabled === false) })
      .catch(() => {})
    return () => stop.abort()
  }, [])

  const aircraft = useMemo(() => {
    const all = snapshot?.aircraft ?? []
    const found = searchMatcher(query)
    const threats = acasThreats(all)
    return all.filter(ac => ac.lat != null && ac.lon != null && passesChoice(ac, filter, threats) && found(ac))
  }, [snapshot?.aircraft, filter, query])
  const visible = useMemo(() => new Set(aircraft.map(ac => ac.icao)), [aircraft])

  const hidden = !aircraft.length && snapshot?.aircraft?.some(ac => ac.lat != null && ac.lon != null)

  function noteOverlay(name, failed) {
    setOverlayFailed(old => !!old[name] === failed ? old : { ...old, [name]: failed })
  }

  function fitAircraft() {
    if (!aircraft.length) return
    const bounds = L.latLngBounds(aircraft.map(ac => [ac.lat, ac.lon]))
    mapRef.current.fitBounds(bounds, { padding: [24, 24], maxZoom: 12 })
    fittedRef.current = true
  }

  // ── Init Leaflet (once on mount) ────────────────────────────────────────
  useEffect(() => {
    if (mapRef.current) return
    // Use receiver position if already known (from App-level status fetch) so the
    // map opens centred correctly without a later re-zoom
    const initCenter = receiverPos ?? [51.5, -0.1]
    const initZoom   = receiverPos ? 9 : 8
    if (receiverPos) initCenteredRef.current = true
    const map = L.map(mountRef.current, { center: initCenter, zoom: initZoom, minZoom: 2, maxZoom: 19, zoomControl: true, preferCanvas: true })
    const streetLayer = L.tileLayer(streetTiles.url, streetTiles.options)
    const topoLayer = L.tileLayer('https://{s}.tile.opentopomap.org/{z}/{x}/{y}.png', {
      attribution:
        '&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a> contributors ' +
        '&copy; <a href="https://opentopomap.org">OpenTopoMap</a>',
      subdomains: 'abc',
      maxZoom: 17,
    })
    const layers = {}
    if (document.createElement('canvas').getContext('webgl2')) {
      for (const [name, style] of [['Dark', 'dark'], ['Light', 'positron']]) {
        layers[name] = maplibreGL({ style: `https://tiles.openfreemap.org/styles/${style}` })
      }
    }
    layers.Dark ??= L.tileLayer(darkTiles.url, darkTiles.options)
    Object.assign(layers, { Street: streetLayer, Terrain: topoLayer })
    layers.Dark.addTo(map)
    L.control.layers(layers, {}, { position: 'topleft' }).addTo(map)
    mapRef.current = map
    setBeamMap(map)
    const observer = new ResizeObserver(() => map.invalidateSize({ pan: false }))
    observer.observe(mountRef.current)
    return () => {
      observer.disconnect()
      closeMap(map)
      mapRef.current = null
      markersRef.current.clear()
      hiresTrailsRef.current.clear()
      labelsRef.current.clear()
      fittedRef.current = false
      initCenteredRef.current = false
      residualLayerRef.current = []
      clearInterval(residualTimerRef.current)
      mlatDotsRef.current.clear()
      mlatSeenRef.current.clear()
      clearInterval(mlatPollRef.current)
    }
  }, [])

  // ── Place receiver marker (App passes the location once it knows it) ──
  useEffect(() => {
    const placeMarker = (lat, lon) => {
      const map = mapRef.current
      if (!map) return
      if (receiverMarkerRef.current) receiverMarkerRef.current.remove()
      receiverMarkerRef.current = L.marker([lat, lon], { icon: RECEIVER_ICON, zIndexOffset: 2000 })
        .bindTooltip('Receiver', { direction: 'top' })
        .addTo(map)
      fittedRef.current = true  // don't auto-fit to aircraft if receiver is known
      // Re-center only if the map was initialised at the fallback coords (receiverPos
      // was null at mount time). If it was already centred at init, leave the user's
      // current viewport alone. initCenteredRef avoids a stale-closure read of the prop.
      if (!initCenteredRef.current) {
        map.setView([lat, lon], 9)
        initCenteredRef.current = true
      }
    }

    if (receiverPos) placeMarker(receiverPos[0], receiverPos[1])
  }, [receiverPos])

  // Share a single set of layers for the selected aircraft and bulk trails.
  useEffect(() => {
    const map = mapRef.current
    if (!map) return
    const trails = hiresTrailsRef.current
    const cutoff = Date.now() / 1000 - trailMinutes * 60
    for (const [icao, entry] of trails) {
      if (!visible.has(icao) || !tracks[icao] || (!showTrails && icao !== selectedIcao)) {
        for (const { layer } of entry.segments.values()) layer.remove()
        trails.delete(icao)
      }
    }
    for (const [icao, points] of Object.entries(tracks)) {
      const selected = icao === selectedIcao
      if (!visible.has(icao) || (!showTrails && !selected)) continue
      let entry = trails.get(icao)
      if (entry && entry.selected !== selected) {
        for (const { layer } of entry.segments.values()) layer.remove()
        entry = null
      }
      if (entry?.points === points && entry.minutes === trailMinutes && entry.oldest >= cutoff) continue
      const segments = updateTrailSegments(map, entry?.segments ?? new Map(), points, selected, cutoff)
      const oldest = segments.values().next().value?.start.ts ?? Infinity
      trails.set(icao, { points, segments, selected, minutes: trailMinutes, oldest })
    }
  }, [showTrails, tracks, selectedIcao, visible, trailMinutes])

  // ── MLAT source dots: poll bulk fixes endpoint, accumulate dots ───────────
  useEffect(() => {
    const clearAllDots = () => {
      mlatDotsRef.current.forEach(srcMap =>
        srcMap.forEach(dots => dots.forEach(d => d.marker.remove()))
      )
      mlatDotsRef.current.clear()
      mlatSeenRef.current.clear()
    }

    if (!showMlatSources) {
      clearAllDots()
      clearInterval(mlatPollRef.current)
      return
    }

    const controller = new AbortController()
    const poll = () => {
      fetch('/api/mlat/fixes', { signal: controller.signal })
        .then(r => r.ok ? r.json() : Promise.reject(new Error()))
        .then(data => {
          const map = mapRef.current
          if (!map || controller.signal.aborted) return
          noteOverlay('sources', false)
          for (const [icao, sources] of Object.entries(data)) {
            if (!markersRef.current.has(icao)) continue
            for (const [src, pts] of Object.entries(sources)) {
              if (!Array.isArray(pts)) continue
              if (!mlatDotsRef.current.has(icao)) mlatDotsRef.current.set(icao, new Map())
              if (!mlatSeenRef.current.has(icao))  mlatSeenRef.current.set(icao, new Map())
              const dotsMap = mlatDotsRef.current.get(icao)
              const seenMap = mlatSeenRef.current.get(icao)
              if (!dotsMap.has(src)) dotsMap.set(src, [])
              if (!seenMap.has(src)) seenMap.set(src, new Set())
              const dots = dotsMap.get(src)
              const seen = seenMap.get(src)
              const color = mlatSrcColor(src)
              const MLAT_DOT_CAP = 200  // max markers per source per aircraft
              for (const [lat, lon] of pts) {
                const key = `${lat},${lon}`
                if (!seen.has(key)) {
                  // Ring-buffer: evict oldest marker when cap reached
                  if (dots.length >= MLAT_DOT_CAP) {
                    const evicted = dots.shift()
                    seen.delete(evicted.key)
                    evicted.marker.remove()
                  }
                  seen.add(key)
                  dots.push({
                    key,
                    marker: L.circleMarker([lat, lon], {
                      radius: 3, color, fillColor: color, fillOpacity: 0.85,
                      weight: 0,
                    })
                      .bindTooltip(escapeHtml(src), { direction: 'top' })
                      .addTo(map),
                  })
                }
              }
            }
          }
        })
        .catch(() => { if (!controller.signal.aborted) noteOverlay('sources', true) })
    }

    poll()
    mlatPollRef.current = setInterval(poll, 2000)
    return () => {
      controller.abort()
      clearInterval(mlatPollRef.current)
    }
  }, [showMlatSources])

  // ── Residual overlay: poll /api/mlat/residuals when enabled ──────────────
  useEffect(() => {
    const clear = () => {
      residualLayerRef.current.forEach(({ marker }) => marker.remove())
      residualLayerRef.current = []
    }

    if (!showResiduals) {
      clear()
      clearInterval(residualTimerRef.current)
      return
    }

    const controller = new AbortController()
    const refresh = () => {
      fetch('/api/mlat/residuals', { signal: controller.signal })
        .then(r => r.ok ? r.json() : Promise.reject(new Error()))
        .then(data => {
          if (!mapRef.current || controller.signal.aborted) return
          noteOverlay('residuals', false)
          clear()
          data.forEach(pt => {
            if (!markersRef.current.has(pt.icao)) return
            const color = residualColor(pt.avg_residual_nm)
            const m = L.circleMarker([pt.lat, pt.lon], {
              radius: 6, color, fillColor: color, fillOpacity: 0.55,
              weight: 1, opacity: 0.8,
            })
              .bindTooltip(
                `${escapeHtml(pt.icao.toUpperCase())}<br>${pt.avg_residual_nm.toFixed(2)} nm<br>${escapeHtml(pt.sources.join(', '))}`,
                { direction: 'top' }
              )
              .addTo(mapRef.current)
            residualLayerRef.current.push({ icao: pt.icao, marker: m })
          })
        })
        .catch(() => { if (!controller.signal.aborted) noteOverlay('residuals', true) })
    }

    refresh()
    residualTimerRef.current = setInterval(refresh, 5000)
    return () => {
      controller.abort()
      clearInterval(residualTimerRef.current)
    }
  }, [showResiduals])

  // ── Compute colour function and legend from current mode + snapshot ───
  const { colorFn, legendItems } = useMemo(() => {
    let colorFn, legendItems

    if (colorMode === 'altitude') {
      colorFn = ac => altColor(ac.altitude)
      legendItems = [
        { label: 'Unknown',  color: NEUTRAL },
      ]
    } else if (colorMode === 'type') {
      colorFn = ac => typeGroupColor(ac.type_code, ac.type_category)
      legendItems = TYPE_GROUPS.map(g => ({ label: g.label, color: g.color }))
        .concat([{ label: 'Other', color: TYPE_GROUP_OTHER_COLOR }])
    } else if (colorMode === 'operator') {
      const { map: opMap, top } = buildNameColorMap(aircraft, 'operator')
      colorFn = ac => opMap[ac.operator] ?? TYPE_GROUP_OTHER_COLOR
      legendItems = top.concat([{ name: 'Other', color: TYPE_GROUP_OTHER_COLOR }])
        .map(({ name, color }) => ({ key: name, label: formatOperator(name), color }))
    } else if (colorMode === 'country') {
      const { map: cMap, top } = buildNameColorMap(aircraft, 'country')
      colorFn = ac => cMap[ac.country] ?? TYPE_GROUP_OTHER_COLOR
      legendItems = top.concat([{ name: 'Other', color: TYPE_GROUP_OTHER_COLOR }])
        .map(({ name, color }) => ({ label: name, color }))
    } else {  // category, stored as "tags"
      colorFn = ac => CATEGORIES[categoryOf(ac)].color
      legendItems = Object.values(CATEGORIES)
    }
    return { colorFn, legendItems }
  }, [colorMode, aircraft])

  // ── Update markers and labels on each snapshot tick ───────────────────
  useEffect(() => {
    const map = mapRef.current
    if (!map) return

    residualLayerRef.current = residualLayerRef.current.filter(({ icao, marker }) => {
      if (visible.has(icao)) return true
      marker.remove()
      return false
    })

    // ── Remove stale markers, labels, and MLAT dots ───────────────────
    for (const [icao, marker] of markersRef.current) {
      if (!visible.has(icao)) {
        marker.remove()
        markersRef.current.delete(icao)
        labelsRef.current.delete(icao)
        // Clear accumulated MLAT dots when aircraft leaves sight
        if (mlatDotsRef.current.has(icao)) {
          mlatDotsRef.current.get(icao).forEach(dots => dots.forEach(d => d.marker.remove()))
          mlatDotsRef.current.delete(icao)
          mlatSeenRef.current.delete(icao)
        }
      }
    }

    // ── Add/update markers ─────────────────────────────────────────────
    for (const ac of aircraft) {
      const color   = colorFn(ac)
      const srcType = isMlatPosition(ac) ? 'mlat' : (!ac.pos_confident ? 'est' : '')
      const icon    = makeIcon(color, ac.track ?? ac.heading_deg, srcType, ac.icao === selectedIcao)
      let marker = markersRef.current.get(ac.icao)
      if (!marker) {
        marker = L.marker([ac.lat, ac.lon], { icon, alt: ac.callsign || ac.icao })
          .on('click', () => onSelectIcao?.(ac.icao))
          .addTo(map)
        markersRef.current.set(ac.icao, marker)
      } else {
        marker.setLatLng([ac.lat, ac.lon])
        if (marker.options.icon !== icon) marker.setIcon(icon)
      }

      const permanent = showLabels || ac.icao === selectedIcao
      const content = permanent ? makeLabelContent(ac)
        : escapeHtml([ac.callsign, ac.type_code, formatOperator(ac.operator)].filter(Boolean).join(' · ') || ac.icao)
      const previous = labelsRef.current.get(ac.icao)
      if (previous?.permanent !== permanent) {
        marker.unbindTooltip()
        marker.bindTooltip(content, permanent
          ? { permanent: true, direction: 'right', offset: [8, 0], className: 'ac-label' }
          : { direction: 'top', offset: [0, -10] })
      } else if (previous.content !== content) {
        marker.setTooltipContent(content)
      }
      labelsRef.current.set(ac.icao, { permanent, content })
    }

    if (!fittedRef.current) fitAircraft()
  }, [aircraft, visible, colorFn, onSelectIcao, showLabels, selectedIcao])

  const [options, setOptions] = useState(false)   // on a narrow screen, whether the controls are shown
  return (
    <div className={styles.page}>
      <div className={styles.toolbar}>
        <input type="search" className={styles.search} value={query} onChange={e => setQuery(e.target.value)}
          placeholder="Search aircraft" aria-label="Search aircraft" />
        <span className={styles.count}>{aircraft.length} aircraft</span>
        <button className={styles.moreButton} aria-expanded={options} aria-controls="map-options" onClick={() => setOptions(!options)}>Filters</button>
        <div id="map-options" className={options ? styles.options : styles.optionsClosed}>
        <select aria-label="Aircraft filter" value={filter} onChange={e => setFilter(e.target.value)}>
          {TRAFFIC_CHOICES.filter(key => key !== 'mlat' || hasMlat || filter === key).map(key =>
            <option key={key} value={key}>{key === 'all' ? 'All aircraft' : filters[key][0]}</option>)}
        </select>
        <button disabled={!aircraft.length} onClick={fitAircraft}>Fit aircraft</button>
        {receiverPos && <button onClick={() => mapRef.current.setView(receiverPos, 9)}>Receiver</button>}
        {onReplay && <button onClick={() => onReplay()}>Replay last 30 min</button>}
        <div className={styles.modeGroup}>
          {COLOR_MODES.map(m => (
            <button
              key={m.value} aria-pressed={colorMode === m.value}
              onClick={() => setPrefs({ colorMode: m.value })}
            >{m.label}</button>
          ))}
        </div>
        <div className={styles.modeGroup}>
          <button
            onClick={() => setPrefs({ showTrails: !showTrails })}
            aria-pressed={showTrails}
          >Trails</button>
          <select aria-label="Trail duration"
            value={trailMinutes} onChange={e => setPrefs({ trailMinutes: Number(e.target.value) })}>
            {TRAIL_MINUTES.map(min => <option key={min} value={min}>{min} min</option>)}
          </select>
          <button
            aria-pressed={showLabels}
            onClick={() => setPrefs({ showLabels: !showLabels })}
          >Labels</button>
          <button
            aria-pressed={showBeams}
            onClick={() => setPrefs({ showBeams: !showBeams })}
            title="Where the located radars are looking"
          >Radar beams</button>
          {showBeams && <select aria-label="Beam length" value={beamAltFt ?? ''} disabled={terrainOff}
            title={terrainOff ? 'Line of sight needs terrain, which is switched off in Settings' : 'How far to draw the beams'}
            onChange={e => setPrefs({ beamAltFt: e.target.value ? Number(e.target.value) : null })}>
            <option value="">As heard</option>
            {SIGHT_ALTITUDES_FT.map(ft => <option key={ft} value={ft}>Line of sight at {ft.toLocaleString()} ft</option>)}
          </select>}
          <button
            aria-pressed={showFloor} disabled={terrainOff || !receiverPos}
            onClick={() => setPrefs({ showFloor: !showFloor })}
            title={terrainOff ? 'The radar floor needs terrain, which is switched off in Settings'
              : receiverPos ? 'The lowest altitude at which four located radars have a clear line of sight' : 'Set the receiver position first'}
          >Radar floor</button>
        </div>
        {hasMlat && <>
        <button
          aria-pressed={showMlatSources}
          onClick={() => setShowMlatSources(v => !v)}
          title="Show the positions each network gave"
        >MLAT networks</button>
        <button
          aria-pressed={showResiduals}
          onClick={() => setShowResiduals(v => !v)}
          title="How closely MLAT networks agree"
        >MLAT agreement</button>
        </>}
        {[[showMlatSources, 'sources', 'networks'], [showResiduals, 'residuals', 'agreement']].map(([on, name, label]) => on && overlayFailed[name] &&
          <span key={name} className={styles.overlayError} role="status">MLAT {label} could not be updated. Trying again.</span>)}
        </div>
      </div>

      <div className={styles.mapArea}>
        {hidden && <div className={styles.noMatch} role="status">
          No aircraft match these filters. <button onClick={() => { setQuery(''); setFilter('all') }}>Clear filters</button>
        </div>}
        <div className={old ? styles.mapOld : styles.mapWrap}><div className={styles.map} ref={mountRef} /></div>
        {children}
      </div>

      <div className={styles.legend}>
        {showBeams && <MapBeams map={beamMap} receiver={receiverPos} aircraft={aircraft} selectedIcao={selectedIcao} altFt={beamAltFt} />}
        {showFloor && <MapFloor map={beamMap} receiver={receiverPos} />}
        {(colorMode === 'altitude' || showTrails || selectedIcao) && (
          <span className={styles.legendItem}>
            {colorMode === 'altitude' ? 'Altitude' : 'Trails'} 0
            <span className={styles.gradient} /> 45k+ ft
          </span>
        )}
        {showResiduals && <span className={styles.legendItem}>Disagreement
          <span style={{ color: residualColor(0) }}>&lt;0.3</span>
          <span style={{ color: residualColor(0.3) }}>0.3–&lt;1</span>
          <span style={{ color: residualColor(1) }}>≥1 nm</span>
        </span>}
        {legendItems.map(({ key, label, color }) => (
          <span key={key ?? label} className={styles.legendItem}>
            <svg width="10" height="10" viewBox="-5 -5 10 10" style={{ flexShrink: 0 }}>
              <circle cx="0" cy="0" r="4" fill={color} />
            </svg>
            {label}
          </span>
        ))}
        <span className={styles.legendSep}>▲ Direction · ● Direction unknown · Blue ring: MLAT · Grey ring: estimated</span>
      </div>
    </div>
  )
}
