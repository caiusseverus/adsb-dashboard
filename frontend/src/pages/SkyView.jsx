import { useEffect, useRef, useState, useCallback, useMemo } from 'react'
import styles from './SkyView.module.css'
import { EMERGENCY_SQUAWKS } from '../utils/squawks'
import { AIRCRAFT_FILTERS, aircraftPassesFilter } from '../utils/aircraftFilter'
import { plausibleMotion } from '../utils/coverageReplay'
import { useLiveTracks } from '../hooks/useLiveTracks'
import { elevDeg as elevation } from '../utils/skyGeometry'
import { analyzeSky, historyBitmap, SIGNAL_LIMITS } from '../utils/skyHistory'
import { useSkyData } from '../hooks/useSkyData'
import SkyCursor from '../components/SkyCursor'
import { SkyAnalysis } from '../components/SkyAnalysis'
import { TYPE_GROUPS, TYPE_GROUP_OTHER_COLOR, getTypeGroup, buildNameColorMap } from '../utils/typeGroups'
import { TEXT_MUTED, TEXT_SOFT } from '../utils/theme'
import PlotList from '../components/PlotList'
import { useWidth } from '../hooks/useWidth'
import { useUrlState } from '../hooks/useUrlState'
import { usePreferences } from '../hooks/usePreference'

// Both plots are drawn at the size they are shown, so labels keep their size on a phone.
const MAX_POLAR        = 600
const MARGIN           = 34   // pixels around the polar disc for labels
// Max distance to register a hover or click; a finger is less exact.
const HOVER_RADIUS_PX  = window.matchMedia('(pointer: coarse)').matches ? 26 : 15
// Break a trail segment if consecutive points are more than this many seconds apart
const MAX_TRAIL_GAP_S  = 20

const MAX_HORIZON_W = 900
const horizonHeight = width => Math.round(Math.min(380, Math.max(260, width * 0.42)))
const HORIZON_ML = 38    // left margin for elevation labels
const HORIZON_MB = 24    // bottom margin for compass labels

// Y-axis scale functions: map elevation fraction [0,1] → display fraction [0,1]
// Fraction 0 = horizon, 1 = maxElev (top of plot)
const SCALES = {
  linear: f => f,
  sqrt:   f => Math.sqrt(f),
  log:    f => f <= 0 ? 0 : Math.log1p(f * Math.E) / Math.log1p(Math.E),
}

const SCALE_OPTIONS = [
  { value: 'linear', label: 'Linear' },
  { value: 'sqrt',   label: '√ Scale' },
  { value: 'log',    label: 'Log Scale' },
]

const FILTERS = [
  { value: 'all',         label: 'All' },
  { value: 'military',    label: 'Military' },
  { value: 'mlat',        label: 'MLAT' },
  { value: 'interesting', label: 'Interesting' },
  { value: 'emergency',   label: 'Emergency' },
]

const COLOR_MODES = [
  { value: 'classification', label: 'Classification' },
  { value: 'type_group',     label: 'Type' },
  { value: 'operator',       label: 'Operator' },
]

// Aircraft colour based on active colour mode.
function acColor(ac, colorMode, operatorMap) {
  if (colorMode === 'type_group') {
    const g = getTypeGroup(ac.type_code, ac.type_category)
    return g ? g.color : TYPE_GROUP_OTHER_COLOR
  }
  if (colorMode === 'operator') {
    return (ac.operator && operatorMap[ac.operator]) ? operatorMap[ac.operator] : TYPE_GROUP_OTHER_COLOR
  }
  // classification (default)
  if (ac.squawk && EMERGENCY_SQUAWKS[ac.squawk]) return '#f85149'
  if (ac.military)    return '#bc8cff'
  if (ac.mlat)        return '#388bfd'
  if (ac.interesting) return '#d29922'
  return '#3fb950'
}

const LIMITS = [5, 10, 15, 30, 60, 90]
const TRAIL_MINUTES = [0, 1, 5, 15, 30]
const HIST_HOURS = [6, 12, 24, 48, 72]
const LAYERS = ['density', 'median', 'dots']
const SKY_PREFS = 'sky.display.v1'


// Both plots use the filtered live aircraft for colour and classification.
// The track payload only contains position samples and a subset of flags.
function drawTrail(ctx, points, project, wrap, cutoff, color, selected, maxGap) {
  ctx.beginPath()
  let prev = null
  for (const point of points) {
    const { ts, bearing_deg: bearing, range_nm: range, altitude_ft: altitude } = point
    if (ts < cutoff) continue
    const pos = bearing == null ? null : project(bearing, range, altitude)
    if (!pos) { prev = null; continue }
    const dt = prev && ts - prev.ts
    if (prev && dt <= maxGap &&
        (!wrap || Math.abs(bearing - prev.bearing_deg) <= 180) &&
        plausibleMotion(prev.bearing_deg, prev.range_nm, bearing, range, dt)) {
      ctx.lineTo(pos.x, pos.y)
    } else {
      ctx.moveTo(pos.x, pos.y)
    }
    prev = point
  }
  ctx.globalAlpha = selected ? 0.85 : 0.35
  ctx.strokeStyle = color
  ctx.lineWidth = selected ? 2.5 : 1.5
  ctx.stroke()
  ctx.globalAlpha = 1
}

// Sizes a canvas for the screen's own pixels. What is drawn on it stays in CSS pixels.
function prepare(canvas, width, height) {
  const ratio = window.devicePixelRatio || 1
  canvas.width = Math.round(width * ratio)
  canvas.height = Math.round(height * ratio)
  const ctx = canvas.getContext('2d')
  ctx.setTransform(ratio, 0, 0, ratio, 0, 0)
  return ctx
}

function findNearestInList(list, mx, my) {
  let best = null, bestDist = HOVER_RADIUS_PX
  for (const h of list) {
    const d = Math.hypot(h.x - mx, h.y - my)
    if (d < bestDist) { best = h; bestDist = d }
  }
  return best
}

export default function SkyView({ snapshot, onSelectIcao, selectedIcao, onReplay, replay = false }) {
  // ── Canvas refs ─────────────────────────────────────────────────────
  const canvasRef         = useRef(null)
  const horizonCanvasRef  = useRef(null)
  const [polarBox, polarWidth] = useWidth()
  const [horizonBox, horizonWidth] = useWidth()
  const CANVAS_SIZE = Math.min(MAX_POLAR, polarWidth)
  const HORIZON_W = Math.min(MAX_HORIZON_W, horizonWidth)
  const HORIZON_H = horizonHeight(HORIZON_W)

  // ── Track / hit data ────────────────────────────────────────────────
  const [prefs, setPrefs] = usePreferences(SKY_PREFS)
  const trailMinutes = TRAIL_MINUTES.includes(prefs.trailMinutes) ? prefs.trailMinutes : 30
  const liveTracks = useLiveTracks(!replay && trailMinutes ? '' : null)
  const tracks = replay ? snapshot.tracks : liveTracks
  const hoverRef           = useRef(null)
  const hitboxesRef        = useRef([])
  const horizonHoverRef    = useRef(null)
  const horizonHitboxesRef = useRef([])

  // ── Component state ─────────────────────────────────────────────────
  const [hoverIcao, setHoverIcao] = useState(null)
  const [query, setQuery] = useUrlState('q', '')
  const [filter, setFilter] = useUrlState('filter', 'all', AIRCRAFT_FILTERS)
  const colorMode = COLOR_MODES.some(m => m.value === prefs.colorMode) ? prefs.colorMode : 'classification'
  const [typeGroup, setTypeGroup] = useUrlState('group', 'all')
  const [typeCode, setTypeCode] = useUrlState('type', 'all')
  const maxElev = LIMITS.includes(prefs.maxElev) ? prefs.maxElev : 30
  const horizonScale = SCALE_OPTIONS.some(m => m.value === prefs.horizonScale) ? prefs.horizonScale : 'sqrt'

  const [showTerrain, setShowTerrain] = useState(true)
  const [histMode, setHistMode] = useUrlState('history', false)
  const [histHours, setHistHours] = useUrlState('hours', 24, HIST_HOURS)
  const [mode, setMode] = useUrlState('layer', 'density', LAYERS)
  const [relative, setRelative] = useUrlState('relative', false)
  const terrain = useSkyData('/api/terrain/ranges')
  const terrainRanges = showTerrain ? terrain.data : null
  const history = useSkyData(histMode ? '/api/history/skyview/points?hours=' + histHours : null, true)
  const histData = history.data
  const receiverAlt = terrain.receiverAlt ?? histData?.receiver_alt_ft ?? 0
  const elevDeg = useCallback((alt, range) => elevation(alt, range, receiverAlt), [receiverAlt])
  const analysis = useMemo(() => histData && analyzeSky(histData.points, receiverAlt), [histData, receiverAlt])
  const limits = relative && mode !== 'density' && analysis?.relative ? analysis.relative : SIGNAL_LIMITS
  const historyLayer = useMemo(() => HORIZON_W > HORIZON_ML && historyBitmap(analysis, mode, limits,
    HORIZON_W - HORIZON_ML, HORIZON_H - HORIZON_MB, maxElev, SCALES[horizonScale]),
  [analysis, mode, limits, maxElev, horizonScale, HORIZON_W, HORIZON_H])

  // ── Filtered aircraft & operator colour map ──────────────────────────
  const baseAircraft = snapshot?.aircraft ?? []
  const aircraft = useMemo(() => {
    const term = query.trim().toLowerCase()
    return baseAircraft.filter(ac =>
      aircraftPassesFilter(ac, filter) &&
      (typeGroup === 'all' || getTypeGroup(ac.type_code, ac.type_category)?.value === typeGroup) &&
      (typeCode === 'all' || ac.type_code === typeCode) &&
      (!term || [ac.icao, ac.callsign, ac.registration, ac.operator, ac.type_code]
        .some(value => value?.toLowerCase().includes(term))))
  }, [snapshot, filter, typeGroup, typeCode, query])
  const hoveredAc = aircraft.find(ac => ac.icao === hoverIcao)

  const visibleTypeCodes = useMemo(() => {
    const eligible = baseAircraft.filter(ac => typeGroup === 'all' ||
      getTypeGroup(ac.type_code, ac.type_category)?.value === typeGroup)
    return [...new Set(eligible.map(ac => ac.type_code).filter(Boolean))].sort()
  }, [snapshot, typeGroup])

  const { map: operatorMap, top: topOperators } = useMemo(
    () => buildNameColorMap(baseAircraft, 'operator'), [snapshot]
  )

  function drawAircraft(ctx, project, wrap, hRef, hitRef) {
    const cutoff = (replay ? snapshot.second : Date.now() / 1000) - trailMinutes * 60
    if (trailMinutes) {
      for (const ac of aircraft) {
        const points = tracks[ac.icao]
        if (points?.length >= 2) {
          drawTrail(ctx, points, project, wrap, cutoff, acColor(ac, colorMode, operatorMap),
            ac.icao === selectedIcao, replay ? 180 : MAX_TRAIL_GAP_S)
        }
      }
    }
    const hitboxes = []
    for (const ac of aircraft) {
      if (ac.bearing_deg == null) continue
      const pos = project(ac.bearing_deg, ac.range_nm, ac.altitude)
      if (!pos) continue
      const color = acColor(ac, colorMode, operatorMap)
      if (ac.icao === hoverIcao || ac.icao === selectedIcao) {
        ctx.beginPath()
        ctx.arc(pos.x, pos.y, 7, 0, Math.PI * 2)
        ctx.strokeStyle = ac.icao === selectedIcao ? '#fff' : color
        ctx.lineWidth = 1.5
        ctx.stroke()
      }
      ctx.beginPath()
      ctx.arc(pos.x, pos.y, 3, 0, Math.PI * 2)
      ctx.fillStyle = color
      ctx.fill()
      hitboxes.push({ icao: ac.icao, x: pos.x, y: pos.y })
    }
    hitRef.current = hitboxes
    if (hRef.current) {
      const { x, y } = hRef.current
      setHoverIcao(findNearestInList(hitboxes, x, y)?.icao ?? null)
    }
  }

  // ── Polar canvas draw ────────────────────────────────────────────────
  useEffect(() => {
    const canvas = canvasRef.current
    if (!canvas || CANVAS_SIZE <= 2 * MARGIN) return
    const ctx = prepare(canvas, CANVAS_SIZE, CANVAS_SIZE)

    const cx = CANVAS_SIZE / 2
    const cy = CANVAS_SIZE / 2
    const R  = CANVAS_SIZE / 2 - MARGIN

    ctx.fillStyle = '#0b0c10'
    ctx.fillRect(0, 0, CANVAS_SIZE, CANVAS_SIZE)

    // Elevation rings
    ;[0, 15, 30, 45, 60, 75].forEach(elev => {
      const r = (90 - elev) / 90 * R
      ctx.beginPath()
      ctx.arc(cx, cy, r, 0, Math.PI * 2)
      ctx.strokeStyle = elev === 0 ? '#30363d' : '#1c2128'
      ctx.lineWidth   = elev === 0 ? 1.5 : 1
      ctx.stroke()
      if (elev > 0) {
        ctx.fillStyle    = '#8795a6'
        ctx.font         = '12px monospace'
        ctx.textAlign    = 'left'
        ctx.textBaseline = 'top'
        ctx.fillText(`${elev}°`, cx + 4, cy - r + 2)
      }
    })

    // Azimuth spokes & compass labels
    const spokes = [
      { deg: 0,   label: 'N',  cardinal: true  },
      { deg: 45,  label: 'NE', cardinal: false },
      { deg: 90,  label: 'E',  cardinal: true  },
      { deg: 135, label: 'SE', cardinal: false },
      { deg: 180, label: 'S',  cardinal: true  },
      { deg: 225, label: 'SW', cardinal: false },
      { deg: 270, label: 'W',  cardinal: true  },
      { deg: 315, label: 'NW', cardinal: false },
    ]
    spokes.forEach(({ deg, label, cardinal }) => {
      const rad = (deg - 90) * Math.PI / 180
      ctx.beginPath()
      ctx.moveTo(cx, cy)
      ctx.lineTo(cx + Math.cos(rad) * R, cy + Math.sin(rad) * R)
      ctx.strokeStyle = cardinal ? '#30363d' : '#1c2128'
      ctx.lineWidth   = 1
      ctx.stroke()
      const lr = R + 18
      ctx.fillStyle    = cardinal ? TEXT_SOFT : TEXT_MUTED
      ctx.font         = cardinal ? 'bold 12px monospace' : '12px monospace'
      ctx.textAlign    = 'center'
      ctx.textBaseline = 'middle'
      ctx.fillText(label, cx + Math.cos(rad) * lr, cy + Math.sin(rad) * lr)
    })
    ctx.textBaseline = 'alphabetic'

    const toXY = (bearing_deg, range_nm, altitude_ft) => {
      const elev = elevDeg(altitude_ft, range_nm)
      if (elev === null || elev < 0) return null
      const rad   = (bearing_deg - 90) * Math.PI / 180
      const rFrac = (90 - Math.max(0, elev)) / 90
      return {
        x: cx + Math.cos(rad) * R * rFrac,
        y: cy + Math.sin(rad) * R * rFrac,
      }
    }

    drawAircraft(ctx, toXY, false, hoverRef, hitboxesRef)
  }, [aircraft, colorMode, elevDeg, tracks, trailMinutes, hoverIcao, selectedIcao, CANVAS_SIZE])

  // ── Horizon canvas draw ──────────────────────────────────────────────
  useEffect(() => {
    const canvas = horizonCanvasRef.current
    if (!canvas || HORIZON_W <= HORIZON_ML) return
    const ctx = prepare(canvas, HORIZON_W, HORIZON_H)

    const plotW   = HORIZON_W - HORIZON_ML
    const plotH   = HORIZON_H - HORIZON_MB
    const scaleFn = SCALES[horizonScale]

    // Convert elevation (degrees) to y pixel — 0° at bottom, maxElev at top
    const elevToY = elev => plotH * (1 - scaleFn(Math.max(0, Math.min(elev, maxElev)) / maxElev))

    ctx.fillStyle = '#0b0c10'
    ctx.fillRect(0, 0, HORIZON_W, HORIZON_H)

    // Map (bearing, range, altitude) → horizon canvas (x, y)
    const toHXY = (bearing_deg, range_nm, altitude_ft) => {
      const elev = elevDeg(altitude_ft, range_nm)
      if (elev === null || elev < 0) return null
      if (elev > maxElev) return null
      return {
        x: HORIZON_ML + (bearing_deg / 360) * plotW,
        y: elevToY(elev),
      }
    }

    // ── Terrain pseudo-3D: layered range bands (back → front) ──────────
    // profiles[0] = 0–25 nm cumulative max, profiles[3] = 0–100 nm.
    // Drawing back-to-front (farthest first) lets closer, darker layers
    // naturally occlude farther ones — correct hidden-surface removal.
    if (terrainRanges?.profiles?.length === 4) {
      const { profiles } = terrainRanges
      // Colours: lightest (farthest, 100 nm) → darkest (closest, 25 nm)
      const fills    = ['#19150f', '#1e190f', '#251f13', '#2e2416']
      const outlines = ['#3a2f1e', '#3e3220', '#433524', '#4a3728']
      // Draw farthest layer first, closest last
      for (let i = profiles.length - 1; i >= 0; i--) {
        const profile = profiles[i]
        if (!profile || profile.length !== 360) continue

        // Filled silhouette
        ctx.beginPath()
        ctx.moveTo(HORIZON_ML, plotH)
        for (let az = 0; az < 360; az++) {
          ctx.lineTo(HORIZON_ML + (az / 360) * plotW, elevToY(profile[az]))
        }
        ctx.lineTo(HORIZON_ML + plotW, plotH)
        ctx.closePath()
        ctx.fillStyle = fills[i]
        ctx.fill()

        // Ridge outline (only on the closest layer — would be invisible on others)
        if (i === 0) {
          ctx.beginPath()
          for (let az = 0; az < 360; az++) {
            const x = HORIZON_ML + (az / 360) * plotW
            const y = elevToY(profile[az])
            if (az === 0) ctx.moveTo(x, y)
            else          ctx.lineTo(x, y)
          }
          ctx.lineTo(HORIZON_ML + plotW, elevToY(profile[0]))
          ctx.strokeStyle = outlines[i]
          ctx.lineWidth   = 1
          ctx.stroke()
        }
      }
    }

    // ── Elevation grid lines ───────────────────────────────────────────
    // Draw at natural degree values regardless of scale
    const step = maxElev <= 5 ? 1 : maxElev <= 10 ? 2 : maxElev <= 30 ? 5 : 15
    for (let e = 0; e <= maxElev; e += step) {
      const y = elevToY(e)
      ctx.beginPath()
      ctx.moveTo(HORIZON_ML, y)
      ctx.lineTo(HORIZON_ML + plotW, y)
      ctx.strokeStyle = e === 0 ? '#30363d' : '#1c2128'
      ctx.lineWidth   = e === 0 ? 1.5 : 1
      ctx.stroke()
      ctx.fillStyle    = '#8795a6'
      ctx.font         = '12px monospace'
      ctx.textAlign    = 'right'
      ctx.textBaseline = 'middle'
      ctx.fillText(`${e}°`, HORIZON_ML - 4, Math.max(6, y))
    }

    // ── Azimuth vertical lines & compass labels ────────────────────────
    const compassPoints = [
      { az: 0,   label: 'N' },
      { az: 45,  label: 'NE' },
      { az: 90,  label: 'E' },
      { az: 135, label: 'SE' },
      { az: 180, label: 'S' },
      { az: 225, label: 'SW' },
      { az: 270, label: 'W' },
      { az: 315, label: 'NW' },
    ]
    compassPoints.forEach(({ az, label }) => {
      const x       = HORIZON_ML + (az / 360) * plotW
      const cardinal = label.length === 1
      ctx.beginPath()
      ctx.setLineDash([4, 4])
      ctx.moveTo(x, 0)
      ctx.lineTo(x, plotH)
      ctx.strokeStyle = cardinal ? '#30363d' : '#1c2128'
      ctx.lineWidth   = 1
      ctx.stroke()
      ctx.setLineDash([])
      ctx.fillStyle    = cardinal ? TEXT_SOFT : TEXT_MUTED
      ctx.font         = cardinal ? 'bold 12px monospace' : '12px monospace'
      ctx.textAlign    = 'center'
      ctx.textBaseline = 'top'
      ctx.fillText(label, x, plotH + 4)
    })
    // N label also at right edge (360°)
    ctx.fillStyle    = '#8b949e'
    ctx.font         = 'bold 12px monospace'
    ctx.textAlign    = 'center'
    ctx.textBaseline = 'top'
    ctx.fillText('N', HORIZON_ML + plotW - 5, plotH + 4)
    ctx.textBaseline = 'alphabetic'

    if (historyLayer) ctx.drawImage(historyLayer, HORIZON_ML, 0, plotW, plotH)

    drawAircraft(ctx, toHXY, true, horizonHoverRef, horizonHitboxesRef)
  }, [aircraft, maxElev, horizonScale, colorMode, terrainRanges, historyLayer, elevDeg, tracks, trailMinutes, hoverIcao, selectedIcao, HORIZON_W, HORIZON_H])

  // ── Pointer helpers ──────────────────────────────────────────────────
  const canvasCoords = (e, canvasEl) => {
    if (!canvasEl) return null
    const rect   = canvasEl.getBoundingClientRect()
    return { x: e.clientX - rect.left, y: e.clientY - rect.top }
  }

  const handleMouseMove = useCallback((e) => {
    const pos = canvasCoords(e, canvasRef.current)
    if (!pos) return
    hoverRef.current = pos
    setHoverIcao(findNearestInList(hitboxesRef.current, pos.x, pos.y)?.icao ?? null)
  }, [])

  const handleMouseLeave = useCallback(() => {
    hoverRef.current = null
    setHoverIcao(null)
  }, [])

  const handleClick = useCallback((e) => {
    const pos = canvasCoords(e, canvasRef.current)
    if (!pos) return
    const hit = findNearestInList(hitboxesRef.current, pos.x, pos.y)
    if (hit && onSelectIcao) onSelectIcao(hit.icao)
  }, [onSelectIcao])

  const handleHorizonMouseMove = useCallback((e) => {
    const pos = canvasCoords(e, horizonCanvasRef.current)
    if (!pos) return
    horizonHoverRef.current = pos
    setHoverIcao(findNearestInList(horizonHitboxesRef.current, pos.x, pos.y)?.icao ?? null)
  }, [])

  const handleHorizonMouseLeave = useCallback(() => {
    horizonHoverRef.current = null
    setHoverIcao(null)
  }, [])

  const handleHorizonClick = useCallback((e) => {
    const pos = canvasCoords(e, horizonCanvasRef.current)
    if (!pos) return
    const hit = findNearestInList(horizonHitboxesRef.current, pos.x, pos.y)
    if (hit && onSelectIcao) onSelectIcao(hit.icao)
  }, [onSelectIcao])

  // Tooltip renderer (shared between both canvases)
  const renderTooltip = (hRef, canvasEl) => {
    if (!hoveredAc || !hRef.current || !canvasEl) return null
    const rect   = canvasEl.getBoundingClientRect()
    const elev   = elevDeg(hoveredAc.altitude, hoveredAc.range_nm)
    const { x, y } = hRef.current
    return (
      <div
        className={styles.tooltip}
        style={{
          left: x < rect.width / 2 ? x + 12 : undefined,
          right: x >= rect.width / 2 ? rect.width - x + 12 : undefined,
          top: y < rect.height / 2 ? y : undefined,
          bottom: y >= rect.height / 2 ? rect.height - y : undefined,
          maxWidth: rect.width / 2 - 12,
          whiteSpace: 'normal',
        }}
      >
        <div className={styles.tooltipIcao}>{hoveredAc.icao}</div>
        {hoveredAc.callsign   && <div>{hoveredAc.callsign}</div>}
        {hoveredAc.altitude  != null && <div>{hoveredAc.altitude.toLocaleString()} ft</div>}
        {hoveredAc.range_nm  != null && <div>{hoveredAc.range_nm} nm</div>}
        <div>Bearing {hoveredAc.bearing_deg?.toFixed(1)}°</div>
        {elev                != null && <div>Elev {elev.toFixed(1)}°</div>}
        {hoveredAc.type_desc && <div className={styles.tooltipMeta}>{hoveredAc.type_desc}</div>}
        <div className={styles.tooltipHint}>{replay ? 'click to highlight' : 'click to open'}</div>
      </div>
    )
  }

  const listed = aircraft.filter(ac => ac.bearing_deg != null)
    .map(ac => ({ ac, elev: elevDeg(ac.altitude, ac.range_nm) })).filter(({ elev }) => elev != null && elev >= 0)
    .sort((a, b) => b.elev - a.elev)
    .map(({ ac, elev }) => ({ id: ac.icao, text: ac.callsign || ac.icao, pressed: ac.icao === selectedIcao,
      detail: `${ac.bearing_deg.toFixed(0)}° · ${elev.toFixed(0)}° up · ${ac.range_nm} nm` }))
  const elevations = aircraft.filter(ac => ac.bearing_deg != null)
    .map(ac => elevDeg(ac.altitude, ac.range_nm)).filter(e => e != null)
  const below = elevations.filter(e => e < 0).length
  const visible = elevations.length - below
  const clipped = elevations.filter(e => e > maxElev).length

  return (
    <div className={styles.container}>
      <div className={styles.header}>
        <h1 className={styles.title}>Sky</h1>
        <p className={styles.subtitle}>
          {visible} {replay ? 'recorded' : 'live'} aircraft plotted · {visible - clipped} within horizon scale
          {clipped > 0 && ` · ${clipped} above ${maxElev}°`}
          {below > 0 && ` · ${below} below 0°`}
        </p>
        <p className={styles.subtitle}>Geometric elevation · receiver {Math.round(receiverAlt)} ft
          {terrain.receiverAlt == null && histData?.receiver_alt_ft == null && ' assumed'} · no refraction</p>
      </div>

      {/* Filter bar */}
      <div className={styles.filterBar}>
        <div className={styles.filterRow}>
          <input type="search" aria-label={replay ? 'Search replay' : 'Search live aircraft'}
            placeholder={replay ? 'Search replay' : 'Search live aircraft'} value={query} onChange={e => setQuery(e.target.value)} />
          <select value={trailMinutes} aria-label="Trail duration"
            onChange={e => setPrefs({ trailMinutes: Number(e.target.value) })}>
            {TRAIL_MINUTES.map(n => <option key={n} value={n}>{n ? `Trails · ${n}m` : 'Trails off'}</option>)}
          </select>
          {onReplay && <button onClick={onReplay}>Replay 30m</button>}
          {COLOR_MODES.map(m => (
            <button
              key={m.value} aria-pressed={colorMode === m.value}
              onClick={() => setPrefs({ colorMode: m.value })}
            >{m.label}</button>
          ))}
        </div>
        <div className={styles.filterRow}>
          {FILTERS.filter(f => !replay || f.value !== 'emergency').map(f => (
            <button
              key={f.value} aria-pressed={filter === f.value}
              onClick={() => setFilter(f.value)}
            >{f.label}</button>
          ))}
          <select aria-label="Aircraft group" value={typeGroup} onChange={e => { setTypeGroup(e.target.value); setTypeCode('all') }}>
            <option value="all">All types</option>
            {TYPE_GROUPS.map(g => <option key={g.value} value={g.value}>{g.label}</option>)}
          </select>
          <select aria-label="Aircraft type" value={typeCode} onChange={e => setTypeCode(e.target.value)}>
            <option value="all">All codes</option>
            {typeCode !== 'all' && !visibleTypeCodes.includes(typeCode) && (
              <option value={typeCode}>{typeCode} · absent</option>
            )}
            {visibleTypeCodes.map(tc => <option key={tc} value={tc}>{tc}</option>)}
          </select>
        </div>
      </div>

      <div className={styles.plots}>
        {/* Polar canvas */}
        <div className={styles.polarBox} ref={polarBox}>
        <div className={styles.canvasWrap}>
          <canvas
            ref={canvasRef}
            role="img" aria-label="Aircraft by direction and elevation, seen from the receiver"
            style={{ width: CANVAS_SIZE, height: CANVAS_SIZE }}
            className={styles.canvas}
            onMouseMove={handleMouseMove}
            onMouseLeave={handleMouseLeave}
            onClick={handleClick}
          />
          {renderTooltip(hoverRef, canvasRef.current)}
        </div>
        </div>

        {/* Horizon canvas */}
        <div className={styles.horizonSection} ref={horizonBox}>
          <div className={styles.horizonHeader}>
            <span className={styles.subtitle}>
              Azimuth (compass) × Elevation — N at both edges, S at centre
              {terrainRanges && <> · terrain (25/50/75/100 nm)</>}
            </span>
            <div className={styles.filterRow}>
              {SCALE_OPTIONS.map(s => (
                <button
                  key={s.value} aria-pressed={horizonScale === s.value}
                  onClick={() => setPrefs({ horizonScale: s.value })}
                >{s.label}</button>
              ))}
            </div>
            <select value={maxElev} aria-label="Maximum elevation"
              onChange={e => setPrefs({ maxElev: Number(e.target.value) })}>
              {LIMITS.map(limit => <option key={limit} value={limit}>0–{limit}°</option>)}
            </select>
            {terrain.data && <button
              aria-pressed={showTerrain} onClick={() => setShowTerrain(v => !v)}>Terrain</button>}
            {terrain.error && <button onClick={terrain.retry}>{terrain.error} · Retry terrain</button>}
            {terrain.loading && <span>Loading terrain…</span>}
            {!replay && <button aria-pressed={histMode}
              onClick={() => setHistMode(v => !v)}
            >{histMode ? 'History on' : 'History'}</button>}
            {histMode && (
              <div className={styles.filterRow}>
                <select aria-label="History duration" value={histHours} onChange={e => setHistHours(Number(e.target.value))}>
                  {HIST_HOURS.map(h => <option key={h} value={h}>{h}h</option>)}
                </select>
                <select aria-label="History layer" value={mode} onChange={e => setMode(e.target.value)}>
                  <option value="density">Sample density</option>
                  <option value="median">Median signal</option>
                  <option value="dots">Signal dots</option>
                </select>
                {mode !== 'density' && <select aria-label="Signal scale"
                  value={relative ? 'relative' : 'fixed'} onChange={e => setRelative(e.target.value === 'relative')}>
                  <option value="fixed">Fixed dBFS</option>
                  <option value="relative">Relative · P5–P95</option>
                </select>}
              </div>
            )}
            {history.loading && <span role="status">Loading history…</span>}
            {history.error && <button onClick={history.retry}>History unavailable · Retry</button>}
            {histData && <span className={styles.subtitle}>All traffic · live filters excluded
              {relative && mode !== 'density' && !analysis.relative && ' · fixed scale (insufficient variation)'}</span>}
          </div>
          <div className={styles.canvasWrap}>
            <canvas
              ref={horizonCanvasRef}
              role="img" aria-label="Aircraft along the horizon, by direction and elevation"
              style={{ width: HORIZON_W, height: HORIZON_H }}
              className={styles.horizonCanvas}
              onMouseMove={handleHorizonMouseMove}
              onMouseLeave={handleHorizonMouseLeave}
              onClick={handleHorizonClick}
            />
            {renderTooltip(horizonHoverRef, horizonCanvasRef.current)}
          </div>
          {analysis && <SkyCursor canvas={horizonCanvasRef} analysis={analysis} terrain={terrainRanges}
            left={HORIZON_ML} bottom={HORIZON_MB} maxElev={maxElev} scale={horizonScale} />}
        </div>
      </div>

      <div className={styles.listed}>
        <PlotList label="Aircraft in the plots" onSelect={onSelectIcao} items={listed} />
      </div>

      {/* Legend — dynamic by colour mode */}
      {colorMode === 'classification' && (
        <div className={styles.legend}>
          <span className={styles.legendItem} style={{ color: '#f85149' }}>● Emergency</span>
          <span className={styles.legendItem} style={{ color: '#bc8cff' }}>● Military</span>
          <span className={styles.legendItem} style={{ color: '#388bfd' }}>● MLAT</span>
          <span className={styles.legendItem} style={{ color: '#d29922' }}>● Interesting</span>
          <span className={styles.legendItem} style={{ color: '#3fb950' }}>● ADS-B</span>
        </div>
      )}
      {colorMode === 'type_group' && (
        <div className={styles.legend}>
          {TYPE_GROUPS.map(g => (
            <span key={g.value} className={styles.legendItem} style={{ color: g.color }}>● {g.label}</span>
          ))}
          <span className={styles.legendItem} style={{ color: TYPE_GROUP_OTHER_COLOR }}>● Other</span>
        </div>
      )}
      {colorMode === 'operator' && topOperators.length > 0 && (
        <div className={styles.legend}>
          {topOperators.map(op => (
            <span key={op.name} className={styles.legendItem} style={{ color: op.color }}>● {op.name}</span>
          ))}
          <span className={styles.legendItem} style={{ color: TYPE_GROUP_OTHER_COLOR }}>● Other</span>
        </div>
      )}
      {histData && <SkyAnalysis data={histData} analysis={analysis} mode={mode} limits={limits} />}
    </div>
  )
}
