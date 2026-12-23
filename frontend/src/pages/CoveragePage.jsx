import { useEffect, useMemo, useRef, useState, useCallback } from 'react'
import * as THREE from 'three'
import { OrbitControls } from 'three/examples/jsm/controls/OrbitControls.js'
import styles from './CoveragePage.module.css'
import { NAMED_PALETTE, TYPE_GROUPS, TYPE_GROUP_OTHER_COLOR, getTypeGroup } from '../utils/typeGroups'
import { buildTerrainMesh } from '../utils/terrain'
import { MAX_TRAIL_IMPLIED_SPEED_KT, plausibleMotion, replayPosition } from '../utils/coverageReplay'
import { haversineNm } from '../utils/geo'
import CoverageFilters from '../components/CoverageFilters'
import CoverageAnalysis from '../components/CoverageAnalysis'
import useCoverageScene from '../hooks/useCoverageScene'
import { cellKey, groundDensity, lineAlpha, matchingTracks, pathSegments, pathWindows, shadowCells, topNames } from '../utils/coverageTracks'
import { fadingLines } from '../utils/fadingLines'
import { responseError } from '../utils/serverError'
import { RequestState } from '../components/RequestState'
import { emptyFilters, isMlatPosition, matchesAircraft, matchesPosition, coverageParams, extendPalette, replayWindow } from '../utils/coverageFilters'
import { useUrlState, useUrlValues } from '../hooks/useUrlState'
import { usePreference } from '../hooks/usePreference'

// Rendering parameters — altScale and curveMode — are owned by useRef inside the
// component and passed explicitly to all builder functions below.

const FEET_PER_NM   = 6076.115
const R_NM          = 3440.065   // Earth radius in NM
const ALT_SCALE_FT  = 45000   // fixed colour scale ceiling — not data-driven

// Break a trail segment on time gap (seconds) or position jump thresholds
const MAX_TRAIL_GAP_S   = 20
const MAX_ALT_RATE_FPM  = 6000
const MAX_ALT_JUMP_FT_WHEN_STATIC_XY = 2000
const MIN_XY_MOVE_FOR_ALT_JUMP_NM = 0.05
const MAX_SOURCE_SWITCH_JUMP_NM = 3

function isTrailSegmentValid(a, b) {
  const dt = b.ts - a.ts
  if (dt <= 0 || dt > MAX_TRAIL_GAP_S) return false
  if (!plausibleMotion(a.bearing, a.range, b.bearing, b.range, dt)) return false
  const dRange = Math.abs((b.range ?? 0) - (a.range ?? 0))

  const distNm = haversineNm(a.lat, a.lon, b.lat, b.lon)
  if (distNm != null) {
    const impliedSpeedKt = (distNm / dt) * 3600
    if (impliedSpeedKt > MAX_TRAIL_IMPLIED_SPEED_KT) return false
    if (!!a.mlat !== !!b.mlat && distNm > MAX_SOURCE_SWITCH_JUMP_NM) return false
  }

  const altA = a.alt ?? 0
  const altB = b.alt ?? 0
  const dAlt = Math.abs(altB - altA)
  const rateFpm = (dAlt / dt) * 60
  if (rateFpm > MAX_ALT_RATE_FPM) return false

  const xyMoveNm = distNm ?? dRange
  if (xyMoveNm < MIN_XY_MOVE_FOR_ALT_JUMP_NM && dAlt > MAX_ALT_JUMP_FT_WHEN_STATIC_XY) return false
  return true
}

// Tag colours — same palette as AircraftTable badges
const C_MILITARY    = new THREE.Color(0xbc8cff)
const C_INTERESTING = new THREE.Color(0xd29922)
const C_STANDARD    = new THREE.Color(0x3fb950)

// Trail colours — match SkyView / badge conventions
const C_TRAIL = {
  acas:        new THREE.Color(0xf85149),
  military:    new THREE.Color(0xbc8cff),
  mlat:        new THREE.Color(0x388bfd),
  interesting: new THREE.Color(0xd29922),
  standard:    new THREE.Color(0x3fb950),
}

// Operator palette — 10 distinct colours + dim grey for "other"
const C_OP_PALETTE   = NAMED_PALETTE.map(h => new THREE.Color(h))
const C_OP_OTHER     = new THREE.Color(0x484f58)

// Type group palette — one colour per group (0–7), plus other
const C_TG_PALETTE   = TYPE_GROUPS.map(g => new THREE.Color(g.color))
const C_TG_OTHER     = new THREE.Color(TYPE_GROUP_OTHER_COLOR)

// Altitude gradient stops: green → yellow → blue → purple
const ALT_STOPS = [
  [0.00, new THREE.Color(0x3fb950)],
  [0.33, new THREE.Color(0xd29922)],
  [0.67, new THREE.Color(0x388bfd)],
  [1.00, new THREE.Color(0xbc8cff)],
]

// Reused to avoid allocating a new THREE.Color on every call (called per point per frame)
const _altColorBuf = new THREE.Color()
function altColor(alt_ft) {
  const t = Math.min(1, Math.max(0, alt_ft / ALT_SCALE_FT))
  for (let i = 1; i < ALT_STOPS.length; i++) {
    const [t0, c0] = ALT_STOPS[i - 1]
    const [t1, c1] = ALT_STOPS[i]
    if (t <= t1) return _altColorBuf.copy(c0).lerp(c1, (t - t0) / (t1 - t0))
  }
  return _altColorBuf.copy(ALT_STOPS[ALT_STOPS.length - 1][1])
}

// [bearing_deg, range_nm, alt_ft] → Three.js world coords
function _toWorldFlat(bearing_deg, range_nm, alt_ft, altScale) {
  const rad = bearing_deg * Math.PI / 180
  return [
    range_nm * Math.sin(rad),
    (alt_ft / FEET_PER_NM) * altScale,
    -range_nm * Math.cos(rad),   // negate: North (0°) → −Z, into scene
  ]
}

function _toWorldCurved(bearing_deg, range_nm, alt_ft, altScale) {
  const R_eff  = R_NM / altScale   // k = altScale: correct relative horizon crossing
  const gc_rad = range_nm / R_eff
  const bRad   = bearing_deg * Math.PI / 180
  const sin_gc = Math.sin(gc_rad)
  const cos_gc = Math.cos(gc_rad)
  const r = R_eff + (alt_ft / FEET_PER_NM) * altScale   // scale before unit-vector multiply
  return [
    r * sin_gc * Math.sin(bRad),
    r * cos_gc - R_eff,            // receiver surface = y=0
    -r * sin_gc * Math.cos(bRad),
  ]
}

function toWorld(bearing_deg, range_nm, alt_ft, altScale, curveMode) {
  return curveMode
    ? _toWorldCurved(bearing_deg, range_nm, alt_ft, altScale)
    : _toWorldFlat(bearing_deg, range_nm, alt_ft, altScale)
}

// Helper: altitude axis line (rebuilt when altScale changes)
function makeAltAxis(altScale) {
  const altTopY = (ALT_SCALE_FT / FEET_PER_NM) * altScale + 5
  const geo = new THREE.BufferGeometry().setFromPoints([
    new THREE.Vector3(0, 0, 0),
    new THREE.Vector3(0, altTopY, 0),
  ])
  return new THREE.Line(geo, new THREE.LineBasicMaterial({ color: 0x484f58 }))
}

// Construct a BufferGeometry from pre-filled typed arrays; colors is optional.
function makeGeo(positions, colors) {
  const geo = new THREE.BufferGeometry()
  geo.setAttribute('position', new THREE.BufferAttribute(positions, 3))
  if (colors) geo.setAttribute('color', new THREE.BufferAttribute(colors, 3))
  return geo
}

// Build a Points object from (already-filtered) raw point data + colour mode
function buildPoints(points, colorMode, altScale, curveMode) {
  const n = points.length
  const positions = new Float32Array(n * 3)
  const colors    = new Float32Array(n * 3)

  for (let i = 0; i < n; i++) {
    const [bearing, range, alt, military, interesting, op_idx, tg_idx, tc_idx, mlat] = points[i]
    const [x, y, z] = toWorld(bearing, range, alt, altScale, curveMode)
    positions[i * 3]     = x
    positions[i * 3 + 1] = y
    positions[i * 3 + 2] = z

    let col
    if (colorMode === 'source') {
      col = mlat ? C_TRAIL.mlat : C_STANDARD
    } else if (colorMode === 'altitude') {
      col = altColor(alt)
    } else if (colorMode === 'operator') {
      col = (op_idx != null && op_idx < 10) ? C_OP_PALETTE[op_idx] : C_OP_OTHER
    } else if (colorMode === 'type_code') {
      col = (tc_idx != null && tc_idx < 10) ? C_OP_PALETTE[tc_idx] : C_OP_OTHER
    } else if (colorMode === 'type_group') {
      col = (tg_idx != null && tg_idx < 8) ? C_TG_PALETTE[tg_idx] : C_TG_OTHER
    } else {
      col = military    ? C_MILITARY
          : mlat        ? C_TRAIL.mlat
          : interesting ? C_INTERESTING
          : C_STANDARD
    }

    colors[i * 3]     = col.r
    colors[i * 3 + 1] = col.g
    colors[i * 3 + 2] = col.b
  }

  const pointSize = n < 500 ? 4 : n < 3000 ? 2.5 : 1.5
  return new THREE.Points(makeGeo(positions, colors), new THREE.PointsMaterial({
    size:            pointSize,
    vertexColors:    true,
    sizeAttenuation: false,
    transparent:     true,
    opacity:         0.8,
  }))
}

const DENSITY_CELL_NM = 4

const NO_NAMES = { operators: [], typeCodes: [] }
const rankNames = tracks => ({ operators: topNames(tracks, 'operator'), typeCodes: topNames(tracks, 'type_code') })

// Faint lines, dimmed where traffic is dense so that routes stay readable.
function buildPaths(paths, density, colorMode, operators, typeCodes, altScale, curveMode) {
  const total = paths.reduce((n, p) => n + p.segments.length, 0)
  if (!total) return null
  const positions = new Float32Array(total * 6)
  const colors    = new Float32Array(total * 6)
  const alphas    = [new Float32Array(total), new Float32Array(total)]   // line starts, line ends
  let line = 0
  for (const { track, segments } of paths) {
    for (const segment of segments) {
      for (let end = 0; end < 2; end++) {
        const [, bearing, range, alt, source] = segment[end]
        const mlat = source ?? track.mlat
        const col = colorMode === 'altitude' ? altColor(alt)
          : sampleColor(track, colorMode, mlat, operators, typeCodes)
        const v = (line * 2 + end) * 3
        positions.set(toWorld(bearing, range, alt, altScale, curveMode), v)
        colors[v] = col.r; colors[v + 1] = col.g; colors[v + 2] = col.b
        alphas[end][line] = lineAlpha(density.get(cellKey(bearing, range, DENSITY_CELL_NM)) ?? 1)
      }
      line++
    }
  }
  return fadingLines(positions, colors, ...alphas)
}

// Ground shadow: brighter cells were crossed by more flights (log scale).
function buildShadow(density, altScale, curveMode) {
  const cells = shadowCells(density)
  if (!cells.length) return null
  const positions = new Float32Array(cells.length * 18)
  const colors    = new Float32Array(cells.length * 24)
  const corners = [[0, 0, 0], [1, 0, 1], [1, 1, 2], [0, 0, 0], [1, 1, 2], [0, 1, 3]]   // anticlockwise from above
  let v = 0
  for (const [col, row, ...levels] of cells) {
    for (const [dx, dy, corner] of corners) {
      const east = (col + dx) * DENSITY_CELL_NM, north = (row + dy) * DENSITY_CELL_NM
      const bearing = Math.atan2(east, north) * 180 / Math.PI
      positions.set(toWorld(bearing, Math.hypot(east, north), 20, altScale, curveMode), v * 3)
      colors.set([0.12, 0.2, 0.35, 0.45 * levels[corner] ** 2], v * 4)
      v++
    }
  }
  const geo = makeGeo(positions)
  geo.setAttribute('color', new THREE.BufferAttribute(colors, 4))
  const mesh = new THREE.Mesh(geo, new THREE.MeshBasicMaterial({
    vertexColors: true, transparent: true, depthWrite: false,
  }))
  mesh.renderOrder = -1
  return mesh
}

// Colour for a live trail/dot based on colorMode.
// Altitude mode is handled per-vertex in buildTrails; this covers the rest.
// Shared colour function for live aircraft dots/trails and timelapse tracks.
// obj may be a live aircraft snapshot or a timelapse track — both shapes supported.
function pointColor(obj, colorMode, operators = [], typeCodes = []) {
  if (colorMode === 'type_group') {
    // Timelapse tracks carry pre-computed tg_idx; live aircraft have type_code/category
    if (obj.tg_idx != null) return obj.tg_idx < 8 ? C_TG_PALETTE[obj.tg_idx] : C_TG_OTHER
    const g = getTypeGroup(obj.type_code, obj.type_category)
    return g ? new THREE.Color(g.color) : C_TG_OTHER
  }
  if (colorMode === 'type_code') {
    // History points carry pre-computed tc_idx; live aircraft carry type_code string
    const idx = obj.tc_idx != null ? obj.tc_idx
              : obj.type_code ? typeCodes.indexOf(obj.type_code) : -1
    return (idx >= 0 && idx < 10) ? C_OP_PALETTE[idx] : C_OP_OTHER
  }
  if (colorMode === 'operator') {
    // History points carry pre-computed op_idx; live aircraft carry operator string
    const idx = obj.op_idx != null ? obj.op_idx
              : obj.operator ? operators.indexOf(obj.operator) : -1
    return (idx >= 0 && idx < 10) ? C_OP_PALETTE[idx] : C_OP_OTHER
  }
  // tag / default
  return obj.acas        ? C_TRAIL.acas
       : obj.military    ? C_TRAIL.military
       : obj.mlat        ? C_TRAIL.mlat
       : obj.interesting ? C_TRAIL.interesting
       : C_TRAIL.standard
}

// Build merged LineSegments for all live aircraft trails
function sampleColor(record, mode, mlat, operators, types) {
  if (mode === 'source') return mlat ? C_TRAIL.mlat : C_STANDARD
  if (mode === 'tag' && !record.acas && !record.military) {
    return mlat ? C_TRAIL.mlat : record.interesting ? C_INTERESTING : C_STANDARD
  }
  return pointColor(record, mode, operators, types)
}

function buildTrails(trails, colorMode, operators, typeCodes, altScale, curveMode) {
  let totalSegs = 0
  for (const pts of Object.values(trails)) {
    if (pts.length < 2) continue
    for (let i = 0; i < pts.length - 1; i++) {
      if (isTrailSegmentValid(pts[i], pts[i + 1])) totalSegs++
    }
  }
  if (totalSegs === 0) return null

  const positions = new Float32Array(totalSegs * 6)   // 2 verts × 3 coords
  const colors    = new Float32Array(totalSegs * 6)   // 2 verts × 3 colours

  let idx = 0
  for (const pts of Object.values(trails)) {
    if (pts.length < 2) continue
    const variable = ['altitude', 'source', 'tag'].includes(colorMode)
    const acCol = variable ? null : pointColor(pts.at(-1), colorMode, operators, typeCodes)

    for (let i = 0; i < pts.length - 1; i++) {
      const a = pts[i], b = pts[i + 1]
      // Skip segment on time gap or impossible position jump (CPR glitch guard)
      if (!isTrailSegmentValid(a, b)) continue
      const [x0, y0, z0] = toWorld(a.bearing, a.range, a.alt ?? 0, altScale, curveMode)
      const [x1, y1, z1] = toWorld(b.bearing, b.range, b.alt ?? 0, altScale, curveMode)
      // Altitude mode: colour each vertex by its own altitude (gradient along trail).
      // _altColorBuf is shared — capture A's rgb before calling altColor again for B.
      const colA = colorMode === 'altitude' ? altColor(a.alt ?? 0) : acCol ?? sampleColor(a, colorMode, a.mlat, operators, typeCodes)
      const rA = colA.r, gA = colA.g, bA = colA.b
      const colB = colorMode === 'altitude' ? altColor(b.alt ?? 0) : acCol ?? sampleColor(b, colorMode, b.mlat, operators, typeCodes)
      positions[idx * 6]     = x0; positions[idx * 6 + 1] = y0; positions[idx * 6 + 2] = z0
      positions[idx * 6 + 3] = x1; positions[idx * 6 + 4] = y1; positions[idx * 6 + 5] = z1
      colors[idx * 6]     = rA;    colors[idx * 6 + 1] = gA;    colors[idx * 6 + 2] = bA
      colors[idx * 6 + 3] = colB.r; colors[idx * 6 + 4] = colB.g; colors[idx * 6 + 5] = colB.b
      idx++
    }
  }

  return new THREE.LineSegments(makeGeo(positions, colors), new THREE.LineBasicMaterial({
    vertexColors: true,
    transparent:  true,
    opacity:      0.75,
  }))
}

// Build a Points object with one bright dot at each aircraft's current position
function buildLiveDots(trails, colorMode, operators, typeCodes, altScale, curveMode) {
  const entries = Object.values(trails).filter(pts => pts.length > 0)
  if (entries.length === 0) return null

  const n = entries.length
  const positions = new Float32Array(n * 3)
  const colors    = new Float32Array(n * 3)

  entries.forEach((pts, i) => {
    const last = pts[pts.length - 1]
    const [x, y, z] = toWorld(last.bearing, last.range, last.alt ?? 0, altScale, curveMode)
    positions[i * 3]     = x
    positions[i * 3 + 1] = y
    positions[i * 3 + 2] = z
    const col = colorMode === 'altitude' ? altColor(last.alt ?? 0)
              : sampleColor(last, colorMode, last.mlat, operators, typeCodes)
    colors[i * 3]     = col.r
    colors[i * 3 + 1] = col.g
    colors[i * 3 + 2] = col.b
  })

  return new THREE.Points(makeGeo(positions, colors), new THREE.PointsMaterial({
    size:            5,
    vertexColors:    true,
    sizeAttenuation: false,
  }))
}

// Opaque earth sphere for curved mode — occludes aircraft/coastline behind the horizon.
// Reuse GPU buffers while the layer fits. Grow on demand and limit drawing to valid vertices.
function updateLiveLayer(ref, key, next) {
  const current = ref[key]
  const count = next?.geometry.attributes.position.count ?? 0
  if (current && next && current.geometry.attributes.position.count >= count) {
    for (const attr of ['position', 'color']) {
      const target = current.geometry.attributes[attr]
      target.array.set(next.geometry.attributes[attr].array)
      target.needsUpdate = true
    }
    current.geometry.setDrawRange(0, count)
    current.material.copy(next.material)
    next.geometry.dispose()
    next.material.dispose()
    return
  }
  if (current) {
    ref.scene.remove(current)
    current.geometry.dispose()
    current.material.dispose()
  }
  if (next) {
    next.frustumCulled = false
    ref.scene.add(next)
  }
  ref[key] = next
}
// R_eff matches the coordinate system: receiver at y=0, earth centre at y=-R_eff.
// polygonOffset pushes it fractionally behind terrain/grid at the same depth.
function buildEarthSphere(altScale) {
  const R_eff = R_NM / altScale
  const geo = new THREE.SphereGeometry(R_eff, 72, 54)
  const mat = new THREE.MeshBasicMaterial({
    color: 0x0b0c10,   // match scene background — curved/flat modes look identical
    polygonOffset: true,
    polygonOffsetFactor: 2,
    polygonOffsetUnits: 1,
  })
  const mesh = new THREE.Mesh(geo, mat)
  mesh.position.set(0, -R_eff, 0)
  return mesh
}

// Range ring — uses toWorld so it curves correctly in curved mode
function makeRing(radius, altScale, curveMode) {
  const pts = []
  for (let i = 0; i <= 128; i++) {
    const bearing = (i / 128) * 360
    const [x, y, z] = toWorld(bearing, radius, 0, altScale, curveMode)
    pts.push(new THREE.Vector3(x, y, z))
  }
  return new THREE.Line(
    new THREE.BufferGeometry().setFromPoints(pts),
    new THREE.LineBasicMaterial({ color: 0x30363d }),
  )
}

// Cardinal spoke — subdivided so it follows Earth's curve in curved mode
function makeSpoke(bearing_deg, length, altScale, curveMode) {
  const STEPS = 32
  const pts = []
  for (let i = 0; i <= STEPS; i++) {
    const r = (i / STEPS) * length
    const [x, y, z] = toWorld(bearing_deg, r, 0, altScale, curveMode)
    pts.push(new THREE.Vector3(x, y, z))
  }
  return new THREE.Line(
    new THREE.BufferGeometry().setFromPoints(pts),
    new THREE.LineBasicMaterial({ color: 0x30363d }),
  )
}

// Rebuild all ring + spoke objects into the scene; dispose old ones first.
// Returns array of the new objects so they can be tracked in sceneRef.gridObjs.
function rebuildGridObjects(scene, existingObjs, altScale, curveMode) {
  for (const obj of existingObjs) {
    scene.remove(obj)
    obj.geometry.dispose()
    obj.material.dispose()
  }
  const objs = []
  for (let r = 50; r <= 250; r += 50) { const o = makeRing(r, altScale, curveMode); scene.add(o); objs.push(o) }
  for (const b of [0, 90, 180, 270]) { const o = makeSpoke(b, 270, altScale, curveMode); scene.add(o); objs.push(o) }
  return objs
}

// Canvas-texture sprite for compass labels
function makeLabel(text, x, z) {
  const c = document.createElement('canvas')
  c.width = 128; c.height = 64
  const ctx = c.getContext('2d')
  ctx.font = 'bold 48px sans-serif'
  ctx.fillStyle = '#c9d1d9'
  ctx.textAlign = 'center'
  ctx.textBaseline = 'middle'
  ctx.fillText(text, 64, 32)
  const sprite = new THREE.Sprite(
    new THREE.SpriteMaterial({ map: new THREE.CanvasTexture(c), transparent: true }),
  )
  sprite.position.set(x, 1, z)
  sprite.scale.set(30, 15, 1)
  return sprite
}

// Build ground-plane LineSegments for coastline + country borders
function buildCoastline(segments, altScale, curveMode) {
  if (!segments || segments.length === 0) return null
  const positions = new Float32Array(segments.length * 6)
  let idx = 0
  for (const [b1, r1, b2, r2] of segments) {
    const [x0, y0, z0] = toWorld(b1, r1, 0, altScale, curveMode)
    const [x1, y1, z1] = toWorld(b2, r2, 0, altScale, curveMode)
    positions[idx++] = x0; positions[idx++] = y0; positions[idx++] = z0
    positions[idx++] = x1; positions[idx++] = y1; positions[idx++] = z1
  }
  return new THREE.LineSegments(makeGeo(positions), new THREE.LineBasicMaterial({
    color: 0x445566,
    transparent: true,
    opacity: 0.75,
  }))
}

// Strip redundant suffixes so labels fit compactly in the 3D view
function shortAirportName(name) {
  return name
    .replace(/\s+international\s+airport$/i, '')
    .replace(/\s+airport$/i, '')
    .replace(/\s+intl\.?$/i, '')
    .trim()
    .slice(0, 20)
}

// Build a THREE.Group containing amber dots + billboard name labels for airports
function buildAirports(airports, altScale, curveMode) {
  if (!airports || airports.length === 0) return null
  const group = new THREE.Group()

  // Dots — single Points object for all airports
  const positions = new Float32Array(airports.length * 3)
  airports.forEach((ap, i) => {
    const [x, y, z] = toWorld(ap.bearing, ap.range_nm, 0, altScale, curveMode)
    positions[i * 3]     = x
    positions[i * 3 + 1] = y + 0.5  // slightly above surface (curved or flat)
    positions[i * 3 + 2] = z
  })
  group.add(new THREE.Points(makeGeo(positions), new THREE.PointsMaterial({
    color: 0xf0a000,
    size: 7,
    sizeAttenuation: false,
  })))

  // Labels — one sprite per airport
  airports.forEach(ap => {
    const label = shortAirportName(ap.name)
    const canvas = document.createElement('canvas')
    canvas.width = 256; canvas.height = 40
    const ctx = canvas.getContext('2d')
    ctx.font = 'bold 22px sans-serif'
    ctx.fillStyle = '#f0a000'
    ctx.textAlign = 'left'
    ctx.textBaseline = 'middle'
    ctx.fillText(label, 4, 20)
    const sprite = new THREE.Sprite(
      new THREE.SpriteMaterial({ map: new THREE.CanvasTexture(canvas), transparent: true }),
    )
    const [x, y, z] = toWorld(ap.bearing, ap.range_nm, 0, altScale, curveMode)
    sprite.position.set(x + 2, y + 3, z)  // offset right of dot, float above surface
    sprite.scale.set(16, 3, 1)
    group.add(sprite)
  })

  return group
}

// ── Timelapse helpers ────────────────────────────────────────────────────────

const TL_MAX_AC          = 500              // pre-allocated aircraft slots
const TRAIL_DURATION_S   = 480             // total trail length: 8 minutes of real time
const TRAIL_INTERVAL_S   = 5              // one interpolated dot every 5 real seconds
const TRAIL_DOTS_PER_AC  = TRAIL_DURATION_S / TRAIL_INTERVAL_S   // = 96
const TL_MAX_TRAIL_DOTS  = TL_MAX_AC * TRAIL_DOTS_PER_AC
const TL_SPEEDS          = [60, 120, 300, 600]
// Background colour to fade trail dots toward (matches scene background #0b0c10)
const TL_BG_R = 11 / 255, TL_BG_G = 12 / 255, TL_BG_B = 16 / 255


// Binary search: index i where points[i][0] <= dt < points[i+1][0]
// Returns -1 if before first point, points.length-1 if at/after last
function findSegIdx(points, dt) {
  if (dt < points[0][0])                      return -1
  if (dt >= points.at(-1)[0]) return points.length - 1
  let lo = 0, hi = points.length - 2
  while (lo < hi) {
    const mid = (lo + hi + 1) >> 1
    if (points[mid][0] <= dt) lo = mid; else hi = mid - 1
  }
  return lo
}


function tlFormatTime(startTs, dt) {
  const d = new Date((startTs + dt) * 1000)
  const hh = String(d.getUTCHours()).padStart(2, '0')
  const mm = String(d.getUTCMinutes()).padStart(2, '0')
  return `${hh}:${mm}:${String(d.getUTCSeconds()).padStart(2, '0')} UTC`
}

function tlDefaultDate() {
  const d = new Date()
  d.setDate(d.getDate() - 1)
  return d.toISOString().slice(0, 10)
}

function _filterTrails(trails, filters, limit) {
  const filtered = {}
  for (const [icao, pts] of Object.entries(trails)) {
    if (!pts.length || !matchesAircraft({ ...pts.at(-1), icao }, filters)) continue
    // Only show the contiguous matching suffix. Never bridge a filtered segment.
    let start = pts.length
    while (start > 0 && pts.length - start < limit) {
      const p = pts[start - 1]
      if (!matchesPosition(filters, p.alt, p.range, p.mlat, p.bearing)) break
      start--
    }
    if (start < pts.length) filtered[icao] = start ? pts.slice(start) : pts
  }
  return filtered
}

function CoverageLegend({ mode, operators, typeCodes, altScale, curveMode, onSelect }) {
  const named = mode === 'operator' || mode === 'type_code'
  const entries = named
    ? (mode === 'operator' ? operators : typeCodes).map((label,i) => [label, NAMED_PALETTE[i]])
    : mode === 'type_group' ? TYPE_GROUPS.map(g => [g.label, g.color])
    : mode === 'source' ? [['Direct ADS-B','#3fb950'],['MLAT','#388bfd']]
    : mode === 'tag' ? [['ACAS (live)','#f85149'],['Military','#bc8cff'],['MLAT','#388bfd'],['Interesting','#d29922'],['Standard','#3fb950']] : []
  return <div className={styles.legend}>
    {mode === 'altitude' && <span className={styles.gradient}>0 · 15k · 30k · 45k+ ft</span>}
    {entries.map(([label,color],i) => {
      const content = <><span className={styles.dot} style={{ background: color }}/>{label}</>
      return mode === 'tag' || mode === 'source' ? <span key={label} className={styles.legendItem}>{content}</span>
        : <button key={label} className={styles.legendItem} title={'Isolate ' + label}
          onClick={() => onSelect(mode === 'type_group' ? {group:TYPE_GROUPS[i].value,type:''}
            : mode === 'operator' ? {operator:label} : {type:label,group:''})}>{content}</button>
    })}
    {(named || mode === 'type_group') && <span className={styles.legendItem}>
      <span className={styles.dot} style={{background:TYPE_GROUP_OTHER_COLOR}}/>Other</span>}
    <span>50 nm rings · vertical ×{altScale}{curveMode && ' · curved'}</span>
  </div>
}

const PATH_PERIODS     = [{ label: '1h', hours: 1 }, { label: '3h', hours: 3 }, { label: '6h', hours: 6 }, { label: '12h', hours: 12 },
  { label: '24h', hours: 24 }, { label: '3d', hours: 72 }, { label: '7d', hours: 168 }]
const DAY_OPTIONS      = [{ label: '24h', value: 1 }, { label: '7d', value: 7 }, { label: '30d', value: 30 }, { label: '90d', value: 90 }]
const MAX_POINT_OPTIONS = [50000, 100000, 200000, 500000]
const DEFAULT_MAX_POINTS = 50000
const COLOUR_MODES = ['type_group', 'type_code', 'altitude', 'operator', 'tag', 'source']
const FILTER_CHOICES = { source: ['', 'direct', 'mlat'], group: ['', ...TYPE_GROUPS.map(g => g.value)] }
// "icao" in the address is the aircraft whose panel is open.
const FILTER_NAMES = { icao: 'focus' }

export default function CoveragePage({ aircraft = [], connected = true }) {
  const mountRef    = useRef(null)
  const sceneRef    = useRef(null)   // { scene, camera, renderer, controls, pointsObj, trailsObj, liveDotsObj }
  const [history, setHistory] = useState(null)
  const [previous, setPrevious] = useState(null)
  const [analysis, setAnalysis] = useUrlState('analysis', '', ['', 'Analyse', 'Compare'])
  const [drawer, setDrawer] = useState('')
  const [terrain, setTerrain] = useState(null)
  const [layerWarnings, setLayerWarnings] = useState({})
  const [terrainError, setTerrainError] = useState('')
  const [envelope, setEnvelope] = useState([])
  const [historyStyle, setHistoryStyle] = useUrlState('style', 'paths', ['paths', 'dots'])   // 'paths' | 'dots'
  const [showShadow, setShowShadow] = usePreference('coverage.shadow', true)
  const [pathHours, setPathHours] = useUrlState('hours', 24, PATH_PERIODS.map(p => p.hours))
  const [lineWidth, setLineWidth] = usePreference('coverage.lineWidth', 2)
  const [pathData, setPathData] = useState({})   // { tracks, loading, error }; loading is the progress text
  const [filters, setFilters] = useUrlValues(emptyFilters, FILTER_CHOICES, FILTER_NAMES)
  const [options, setOptions] = useState({})
  const [stale, setStale] = useState(false)
  useEffect(() => {
    setStale(false)
    const timer = setTimeout(() => setStale(true), MAX_TRAIL_GAP_S * 1000)
    return () => clearTimeout(timer)
  }, [aircraft])
  const [liveStats, setLiveStats] = useState('')
  const [replayLabel, setReplayLabel] = useState('')
  const [replayTracks, setReplayTracks] = useState(null)
  const [dotSize, setDotSize] = usePreference('coverage.dotSize', 5)
  const [opacity, setOpacity] = usePreference('coverage.opacity', 0.8)
  const [pointSize, setPointSize] = usePreference('coverage.pointSize', 0)
  const [periodEnd, setPeriodEnd] = useUrlState('end', '')
  const [refresh, setRefresh] = useState(0)
  const [backfill, setBackfill] = useState(0)
  const selectIcao = useCallback(icao => setFilters({ icao }), [setFilters])
  const replayCount = useRef(null)
  const restartRef = useRef(null)
  const requestRef = useRef(null)
  const loopRef = useRef(null)
  const filterRef = useRef(filters)
  const trailsRef   = useRef({})     // live trail buffer: { icao: [{bearing,range,alt,...}] }

  const [terrainEnabled, setTerrainEnabled] = useState(true)
  useEffect(() => {
    fetch('/api/status')
      .then(r => r.ok ? r.json() : null)
      .then(d => { if (d?.config?.terrain_enabled === false) setTerrainEnabled(false) })
      .catch(() => {})
  }, [])
  const compassRef  = useRef(null)   // ref to inner compass ring div (rotated via JS, not React state)

  const [days, setDays] = useUrlState('days', 1, DAY_OPTIONS.map(d => d.value))
  const [maxPoints, setMaxPoints] = useUrlState('points', DEFAULT_MAX_POINTS, MAX_POINT_OPTIONS)
  const [colorMode, setColorMode] = useUrlState('colour', 'type_group', COLOUR_MODES)
  const [showMode, setShowMode] = useUrlState('show', 'both', ['both', 'history', 'live'])  // 'both' | 'live' | 'history'
  const [loadingPhase, setLoadingPhase] = useState(null)
  const [error,        setError]        = useState(null)

  const [operators,    setOperators]    = useState([])
  const [typeCodes,    setTypeCodes]    = useState([])


  const [showCoastline, setShowCoastline] = usePreference('coverage.coastline', true)
  const showCoastlineRef = useRef(showCoastline)  // avoids stale closure in fetch callback
  const [showAirportsLarge, setShowAirportsLarge] = usePreference('coverage.largeAirports', true)
  const [showAirportsMedium, setShowAirportsMedium] = usePreference('coverage.mediumAirports', false)
  const showAirportsLargeRef  = useRef(showAirportsLarge)
  const showAirportsMediumRef = useRef(showAirportsMedium)
  const airportsLargeDataRef  = useRef(null)   // raw airport arrays for rebuild on mode change
  const airportsMediumDataRef = useRef(null)

  // ── Timelapse state ──────────────────────────────────────────────────
  const [tlActive,  setTlActive]  = useState(false)
  const [tlLoading, setTlLoading] = useState(false)
  const [tlError,   setTlError]   = useState(null)
  const [tlPlaying, setTlPlaying] = useState(false)
  const [tlSpeed,   setTlSpeed]   = useState(120)
  const [tlDate,    setTlDate]    = useState(tlDefaultDate)
  const [tlIsLive,  setTlIsLive]  = useState(true)   // true = hires last-24h; false = historical date

  // Refs — avoid stale closures in the RAF loop
  const tlDataRef      = useRef(null)   // loaded track data
  const tlCurrentDtRef = useRef(0)      // current playback offset (seconds)
  const tlPlayingRef   = useRef(false)
  const tlSpeedRef     = useRef(120)
  const tlRafRef       = useRef(null)
  const tlLastRafRef   = useRef(null)
  const tlGeosRef      = useRef(null)   // { dotGeo, trailGeo, dotsObj, trailsObj }
  const tlScrubberRef  = useRef(null)   // range <input> DOM node
  const tlTimeLabelRef = useRef(null)   // time display <span> DOM node
  const coastlineDataRef = useRef(null)
  const tlIsLiveRef    = useRef(true)   // mirrors tlIsLive for use in RAF/timeout closures
  const colorModeRef   = useRef('type_group')
  const tlActiveRef    = useRef(false)  // mirrors tlActive for use in non-reactive closures
  const tlOperatorsRef  = useRef([])   // top-10 operators among filtered replay tracks
  const tlTypeCodesRef  = useRef([])   // top-10 type codes among filtered replay tracks
  const needsHistory = !tlActive && showMode !== 'live'
  const needsPoints = needsHistory && historyStyle === 'dots'
  const needsPaths = needsHistory && historyStyle === 'paths'
  const compare = analysis === 'Compare'
  const needsLive = !tlActive && showMode !== 'history'

  // ── Receiver view state ──────────────────────────────────────────────
  const [receiverView,   setReceiverView]   = useState(false)
  const recvAzRef  = useRef(0)    // look azimuth degrees (0 = north)
  const recvElRef  = useRef(3)    // look elevation degrees above horizon
  // Center-cell terrain elevation in metres — populated by terrain fetch, 0 when no terrain
  const terrainCenterElevMRef = useRef(0)
  // When non-null, the RAF animate loop applies receiver camera instead of controls.update()
  const receiverCamRef = useRef(null)

  // ── Terrain / coordinate-mode state ─────────────────────────────────
  const [showTerrain,   setShowTerrain]   = useState(false)
  const [terrainWire,   setTerrainWire]   = useState(false)
  const terrainWireRef  = useRef(false)   // ref so async terrain fetch reads current value
  const [terrainHiRes,  setTerrainHiRes]  = useState(false)
  const [terrainLoading, setTerrainLoading] = useState(false)
  const [curveMode,    setCurveMode]    = useState(false)
  const [altScale,     setAltScale]     = useState(8)
  // Refs so RAF loop and async effects always read the current coordinate params
  // without being captured in stale closures.
  const altScaleRef  = useRef(8)
  const curveModeRef = useRef(false)

  // Trail length in points — user-adjustable, persisted in localStorage
  const TRAIL_OPTS = [{ label: '1 min', pts: 60 }, { label: '3 min', pts: 180 }, { label: '5 min', pts: 300 }, { label: '10 min', pts: 600 }]
  const [maxTrailPts, setMaxTrailPts] = usePreference('coverage_trail_pts', 180)
  const maxTrailPtsRef = useRef(maxTrailPts)
  // sceneVersion bumps to force a full redraw when coordinate params change
  const [sceneVersion, setSceneVersion] = useState(0)

  // ── Initialise Three.js (once) ──────────────────────────────────────
  useEffect(() => {
    const container = mountRef.current
    if (!container) return
    const W = container.clientWidth, H = container.clientHeight

    const scene    = new THREE.Scene()
    scene.background = new THREE.Color(0x0b0c10)

    // Lighting for terrain (MeshLambertMaterial). Points use MeshBasicMaterial so unaffected.
    const dirLight = new THREE.DirectionalLight(0xffffff, 1.0)
    dirLight.position.set(1, 3, 1)   // high-angle sun from NE
    scene.add(dirLight)
    scene.add(new THREE.AmbientLight(0x404050, 0.7))  // fill so shadowed faces aren't black

    const camera = new THREE.PerspectiveCamera(50, W / H, 0.1, 5000)
    camera.position.set(0, 90, 260)

    let renderer
    try {
      renderer = new THREE.WebGLRenderer({ antialias: true })
    } catch (error) {
      // Nothing on this page works without it. The page's ErrorBoundary shows this message.
      error.userMessage = '3D Coverage needs WebGL, which is missing or turned off in this browser. '
        + 'Turn on hardware acceleration in the browser settings, then reload.'
      throw error
    }
    renderer.setPixelRatio(window.devicePixelRatio)
    renderer.setSize(W, H)
    container.appendChild(renderer.domElement)

    const controls = new OrbitControls(camera, renderer.domElement)
    controls.target.set(0, 25, 0)
    controls.enableDamping = true
    controls.dampingFactor = 0.08
    controls.minDistance   = 10
    controls.maxDistance   = 800
    controls.update()

    const initialGridObjs = rebuildGridObjects(scene, [], altScaleRef.current, curveModeRef.current)

    const LR = 278
    scene.add(makeLabel('N',    0, -LR))
    scene.add(makeLabel('S',    0,  LR))
    scene.add(makeLabel('E',  LR,    0))
    scene.add(makeLabel('W', -LR,    0))

    const altAxis = makeAltAxis(altScaleRef.current)
    scene.add(altAxis)

    // Update the 2D compass rose to match the camera's horizontal azimuth.
    // Direct DOM manipulation (not React state) to avoid a re-render every frame.
    const updateCompass = () => {
      if (!compassRef.current) return
      const angle = Math.atan2(camera.position.x, camera.position.z) * (180 / Math.PI)
      compassRef.current.style.transform = `rotate(${angle}deg)`
    }
    controls.addEventListener('change', updateCompass)
    updateCompass()  // set correct initial rotation

    let rafId = 0
    const invalidate = () => {
      if (!rafId) rafId = requestAnimationFrame(animate)
    }
    const animate = () => {
      rafId = 0
      const rc = receiverCamRef.current
      if (rc) {
        // Receiver view: same altScale× coordinate space as aircraft and terrain.
        // Camera y = (terrain_elev + 10 ft) * altScale — both scale together so
        // the receiver always sits 10-ft*altScale above the terrain surface.
        // An aircraft is above the camera whenever alt_ft > terrain_elev_ft + 10,
        // which is true for any aircraft genuinely above the receiver location.
        const recvY = (Math.max(0, terrainCenterElevMRef.current) / 1852 + 10 / FEET_PER_NM) * altScaleRef.current
        const az = rc.az * Math.PI / 180
        const el = rc.el * Math.PI / 180
        camera.position.set(0, recvY, 0)
        camera.lookAt(
          Math.sin(az) * Math.cos(el) * 5000,
          recvY + Math.sin(el) * 5000,
          -Math.cos(az) * Math.cos(el) * 5000,
        )
      } else {
        controls.update()
      }
      renderer.render(scene, sceneRef.current?.viewCamera?.() ?? camera)
    }
    controls.addEventListener('change', invalidate)
    scene.addEventListener('childadded', invalidate)
    scene.addEventListener('childremoved', invalidate)
    invalidate()

    sceneRef.current = { invalidate, toWorld: (b,r,a) => toWorld(b,r,a,altScaleRef.current,curveModeRef.current), scene, camera, renderer, controls, pointsObj: null, trailsObj: null, liveDotsObj: null, coastlineObj: null, airportsLargeObj: null, airportsMediumObj: null, terrainObjs: [], earthObj: null, altAxisObj: altAxis, gridObjs: initialGridObjs }

    return () => {
      cancelAnimationFrame(rafId)
      rafId = -1
      controls.removeEventListener('change', invalidate)
      controls.removeEventListener('change', updateCompass)
      controls.dispose()
      scene.removeEventListener('childadded', invalidate)
      scene.removeEventListener('childremoved', invalidate)
      scene.traverse(obj => {
        obj.geometry?.dispose()
        obj.material?.map?.dispose()
        obj.material?.dispose()
      })
      renderer.dispose()
      if (container.contains(renderer.domElement)) container.removeChild(renderer.domElement)
      sceneRef.current = null
    }
  }, [])

  const { preset, hover } = useCoverageScene(sceneRef, mountRef, aircraft, envelope, sceneVersion, selectIcao)
  useEffect(() => {
    sceneRef.current?.invalidate()
  }, [showCoastline, showAirportsLarge, showAirportsMedium, terrainWire, receiverView, tlActive, sceneVersion])

  useEffect(() => {
    const controller = new AbortController()
    fetch('/api/coverage/coastline', { signal: controller.signal })
      .then(r => r.ok ? r.json() : null)
      .then(data => {
        if (controller.signal.aborted) return
        if (!data?.segments?.length) throw new Error()
        coastlineDataRef.current = data.segments   // store for rebuilds
        const ref = sceneRef.current
        if (!ref) return
        const obj = buildCoastline(data.segments, altScaleRef.current, curveModeRef.current)
        if (!obj) return
        obj.visible = showCoastlineRef.current
        ref.scene.add(obj)
        ref.coastlineObj = obj
      })
      .catch(() => { if (!controller.signal.aborted) setLayerWarnings(w => ({...w, coast:true})) })
    return () => controller.abort()
  }, [])  // eslint-disable-line react-hooks/exhaustive-deps

  // ── Fetch and render airports (large + medium fetched separately) ────
  useEffect(() => {
    const controller = new AbortController()
    function fetchLayer(types, refKey, dataRef, visibleRef) {
      fetch(`/api/coverage/airports?types=${types}`, { signal: controller.signal })
        .then(r => r.ok ? r.json() : null)
        .then(data => {
          if (controller.signal.aborted) return
          if (!data?.airports?.length) throw new Error()
          dataRef.current = data.airports   // store for rebuild on mode change
          const ref = sceneRef.current
          if (!ref) return
          const obj = buildAirports(data.airports, altScaleRef.current, curveModeRef.current)
          if (!obj) return
          obj.visible = visibleRef.current
          ref.scene.add(obj)
          ref[refKey] = obj
        })
        .catch(() => { if (!controller.signal.aborted) setLayerWarnings(w => ({...w, [types]:true})) })
    }
    fetchLayer('large_airport',  'airportsLargeObj',  airportsLargeDataRef,  showAirportsLargeRef)
    fetchLayer('medium_airport', 'airportsMediumObj', airportsMediumDataRef, showAirportsMediumRef)
    return () => controller.abort()
  }, [])  // eslint-disable-line react-hooks/exhaustive-deps

  // ── Keep colorModeRef + filter refs in sync for the timelapse RAF loop ─
  useEffect(() => { colorModeRef.current    = colorMode }, [colorMode])
  useEffect(() => { filterRef.current = filters }, [filters])

  // ── Sync coordinate params into refs, bump scene version ──
  // Must update refs BEFORE setSceneVersion so the redrawn scene sees new values.
  const bumpScene = useCallback((newAltScale, newCurveMode) => {
    altScaleRef.current  = newAltScale
    curveModeRef.current = newCurveMode
    setSceneVersion(v => v + 1)
  }, [])

  // ── Extend camera far plane in curved mode (scene extends much further) ─
  useEffect(() => {
    const ref = sceneRef.current
    if (!ref) return
    curveModeRef.current = curveMode
    ref.camera.far = curveMode ? 20000 : 5000
    ref.camera.updateProjectionMatrix()
  }, [curveMode])

  // ── Rebuild altitude axis when altScale changes ──────────────────────
  useEffect(() => {
    const ref = sceneRef.current
    if (!ref?.altAxisObj) return
    ref.scene.remove(ref.altAxisObj)
    ref.altAxisObj.geometry.dispose()
    ref.altAxisObj.material.dispose()
    const newAxis = makeAltAxis(altScale)
    ref.scene.add(newAxis)
    ref.altAxisObj = newAxis
  }, [altScale])

  // ── Rebuild rings/spokes and coastline when coordinate mode changes ──
  // (sceneVersion bumps whenever altScale or curveMode change)
  useEffect(() => {
    const ref = sceneRef.current
    if (!ref) return
    const as = altScaleRef.current, cm = curveModeRef.current
    // Rings + spokes
    ref.gridObjs = rebuildGridObjects(ref.scene, ref.gridObjs ?? [], as, cm)
    // Earth sphere — opaque globe in curved mode so objects behind the horizon are occluded
    if (ref.earthObj) {
      ref.scene.remove(ref.earthObj)
      ref.earthObj.geometry.dispose()
      ref.earthObj.material.dispose()
      ref.earthObj = null
    }
    if (cm) {
      ref.earthObj = buildEarthSphere(as)
      ref.scene.add(ref.earthObj)
    }
    // Coastline — rebuild from stored segments so no re-fetch needed
    const segs = coastlineDataRef.current
    if (segs?.length) {
      if (ref.coastlineObj) {
        ref.scene.remove(ref.coastlineObj)
        ref.coastlineObj.geometry.dispose()
        ref.coastlineObj.material.dispose()
      }
      const obj = buildCoastline(segs, as, cm)
      if (obj) {
        obj.visible = showCoastlineRef.current
        ref.scene.add(obj)
        ref.coastlineObj = obj
      }
    }
    // Airports — rebuild so positions follow curved/flat coordinate change
    function rebuildAirportLayer(refKey, dataRef, visRef) {
      const existing = ref[refKey]
      if (existing) {
        ref.scene.remove(existing)
        existing.traverse(child => {
          if (child.geometry) child.geometry.dispose()
          if (child.material) { child.material.map?.dispose(); child.material.dispose() }
        })
      }
      const airports = dataRef.current
      if (airports?.length) {
        const obj = buildAirports(airports, as, cm)
        if (obj) { obj.visible = visRef.current; ref.scene.add(obj); ref[refKey] = obj }
      }
    }
    rebuildAirportLayer('airportsLargeObj',  airportsLargeDataRef,  showAirportsLargeRef)
    rebuildAirportLayer('airportsMediumObj', airportsMediumDataRef, showAirportsMediumRef)
  }, [sceneVersion])  // eslint-disable-line react-hooks/exhaustive-deps

  // ── Terrain: fetch LOD zones when showTerrain toggles or scene redraws ─
  useEffect(() => {
    const ref = sceneRef.current
    if (!ref) return
    // Dispose all existing terrain meshes tracked from previous runs
    for (const obj of ref.terrainObjs) {
      ref.scene.remove(obj)
      obj.geometry.dispose()
      // traverse disposes child materials too (e.g. depthMesh's MeshBasicMaterial)
      obj.traverse(child => { if (child.material) child.material.dispose() })
    }
    ref.terrainObjs = []
    setTerrainError('')
    if (!showTerrain) {
      setTerrainLoading(false)
      setTerrain(null)
      terrainCenterElevMRef.current = 0
      return
    }

    // Single uniform grid — consistent resolution across full 400nm radius
    let cancelled = false
    const controller = new AbortController()
    const localMeshes = []   // meshes added by this effect run, for cleanup on cancel
    ;(async () => {
      setTerrainLoading(true)
      try {
        const gridN = terrainHiRes ? 2048 : 512
        const resp = await fetch(`/api/terrain/grid?radius_nm=400&grid_n=${gridN}&min_radius_nm=0`, {signal:controller.signal})
        if (cancelled) return
        if (!resp.ok) throw new Error('Terrain unavailable')
        const buf = await resp.arrayBuffer()
        if (cancelled) return
        const r2 = sceneRef.current
        if (!r2) return
        const data = {
          grid_n:    parseInt(resp.headers.get('X-Grid-N')),
          step_nm:   parseFloat(resp.headers.get('X-Step-Nm')),
          elevations: new Int16Array(buf),
        }
        setTerrain(data)
        const ci = Math.floor(data.grid_n / 2) * data.grid_n + Math.floor(data.grid_n / 2)
        terrainCenterElevMRef.current = Math.max(0, data.elevations[ci] ?? 0)
        const mesh = buildTerrainMesh(data, altScaleRef.current, curveModeRef.current, altScaleRef.current)
        mesh.material.wireframe = terrainWireRef.current
        r2.scene.add(mesh)
        r2.terrainObjs.push(mesh)
        localMeshes.push(mesh)
      } catch {
        if (!cancelled) {
          setTerrain(null)
          setTerrainError('Terrain unavailable')
        }
      } finally {
        if (!cancelled) setTerrainLoading(false)
      }
    })()
    return () => {
      cancelled = true
      controller.abort()
      // Remove any meshes added before cancellation
      const r2 = sceneRef.current
      for (const obj of localMeshes) {
        if (r2) r2.scene.remove(obj)
        obj.geometry.dispose()
        obj.traverse(child => { if (child.material) child.material.dispose() })
      }
      if (r2) r2.terrainObjs = r2.terrainObjs.filter(o => !localMeshes.includes(o))
    }
  }, [showTerrain, terrainHiRes, sceneVersion])  // eslint-disable-line react-hooks/exhaustive-deps

  // ── Terrain wireframe toggle (no rebuild needed) ─────────────────────
  useEffect(() => {
    terrainWireRef.current = terrainWire
    const ref = sceneRef.current
    if (!ref) return
    for (const obj of ref.terrainObjs) obj.material.wireframe = terrainWire
  }, [terrainWire])

  // ── Receiver view — fixed camera at receiver, mouse look ─────────────
  // receiverCamRef drives the RAF loop: non-null = receiver view active.
  // The RAF reads it every frame so controls.update() is bypassed entirely —
  // no damping residual can override the camera orientation.
  useEffect(() => {
    const ref = sceneRef.current
    if (!ref) return

    if (!receiverView) {
      receiverCamRef.current = null
      ref.controls.enabled = true
      ref.camera.position.set(0, 90, 260)
      ref.controls.target.set(0, 25, 0)
      ref.controls.update()
      return
    }

    ref.controls.enabled = false
    // Initialise cam state; RAF picks it up next frame
    receiverCamRef.current = {
      az: recvAzRef.current,
      el: recvElRef.current,
    }

    let lastX = 0, lastY = 0, dragging = false
    function onDown(e) { dragging = true; lastX = e.clientX; lastY = e.clientY }
    function onMove(e) {
      if (!dragging) return
      recvAzRef.current = (recvAzRef.current + (e.clientX - lastX) * 0.3) % 360
      recvElRef.current = Math.max(-85, Math.min(85, recvElRef.current - (e.clientY - lastY) * 0.2))
      lastX = e.clientX; lastY = e.clientY
      // Update the ref the RAF reads — camera applied next frame
      receiverCamRef.current = {
        az: recvAzRef.current,
        el: recvElRef.current,
      }
      ref.invalidate()
    }
    function onUp() { dragging = false }

    const canvas = ref.renderer.domElement
    canvas.addEventListener('mousedown', onDown)
    window.addEventListener('mousemove', onMove)
    window.addEventListener('mouseup',   onUp)
    return () => {
      canvas.removeEventListener('mousedown', onDown)
      window.removeEventListener('mousemove', onMove)
      window.removeEventListener('mouseup',   onUp)
    }
  }, [receiverView])  // sceneVersion intentionally excluded — RAF reads altScaleRef.current live

  // ── Timelapse: render one frame into pre-allocated geometries ────────
  const renderTlFrame = useCallback((dt) => {
    const geos = tlGeosRef.current
    const data = tlDataRef.current
    if (!geos || !data) return

    const { dotGeo, trailGeo } = geos
    const dp = dotGeo.attributes.position.array
    const dc = dotGeo.attributes.color.array
    const tp = trailGeo.attributes.position.array
    const tc = trailGeo.attributes.color.array
    const mode = colorModeRef.current

    let di = 0   // dot vertex index
    let ti = 0   // trail segment index

    const filters = filterRef.current
    for (const track of data.tracks) {
      if (!matchesAircraft(track, filters)) continue

      const pts    = track.points
      if (dt < pts[0][0] || dt > pts.at(-1)[0]) continue
      const si = findSegIdx(pts, dt)
      const p0 = pts[si], p1 = pts[si + 1] ?? p0
      const [, bearing, range, alt] = replayPosition(p0, p1, dt)
      if (!matchesPosition(filters, alt, range, p0[4] ?? track.mlat, bearing)) continue
      if (di >= TL_MAX_AC) break
      const [x, y, z] = toWorld(bearing, range, alt, altScaleRef.current, curveModeRef.current)
      dp[di * 3] = x; dp[di * 3 + 1] = y; dp[di * 3 + 2] = z
      const source = p0[4] ?? track.mlat
      const col = mode === 'altitude' ? altColor(alt)
        : sampleColor(track, mode, source, tlOperatorsRef.current, tlTypeCodesRef.current)
      dc[di * 3] = col.r; dc[di * 3 + 1] = col.g; dc[di * 3 + 2] = col.b
      di++

      // Trail as LineSegments: lead → dot₁ → dot₂ → … → dotN
      // Seeded from the lead dot position/colour so the first segment connects
      // seamlessly. Each step emits one segment [prev, current]; interior points
      // are not duplicated in memory — they're computed and forwarded as "prev".
      const anchor = Math.floor(dt / TRAIL_INTERVAL_S) * TRAIL_INTERVAL_S
      let sd = si
      let prevX = x, prevY = y, prevZ = z
      let prevFR = col.r, prevFG = col.g, prevFB = col.b   // lead is full brightness
      for (let step = 1; step <= TRAIL_DOTS_PER_AC && ti < TL_MAX_TRAIL_DOTS; step++) {
        const tDot = anchor - step * TRAIL_INTERVAL_S
        if (tDot < pts[0][0]) break                      // before track started
        while (sd > 0 && pts[sd][0] > tDot) sd--        // walk backward
        const q0 = pts[sd], q1 = pts[Math.min(sd + 1, pts.length - 1)]
        const [, bD, rD, altD] = replayPosition(q0, q1, tDot)
        if (!matchesPosition(filters, altD, rD, q0[4] ?? track.mlat, bD)) break
        const fade = 1 - (step * TRAIL_INTERVAL_S) / (TRAIL_DURATION_S + TRAIL_INTERVAL_S)
        const cD = mode === 'altitude' ? altColor(altD)
          : mode === 'tag' || mode === 'source'
            ? sampleColor(track, mode, q0[4] ?? track.mlat, tlOperatorsRef.current, tlTypeCodesRef.current)
            : col
        const [wx, wy, wz] = toWorld(bD, rD, altD, altScaleRef.current, curveModeRef.current)
        const fr = cD.r * fade + TL_BG_R * (1 - fade)
        const fg = cD.g * fade + TL_BG_G * (1 - fade)
        const fb = cD.b * fade + TL_BG_B * (1 - fade)
        // Emit segment [prev → current] as a LineSegments pair
        const base = ti * 6
        tp[base]     = prevX;  tp[base + 1] = prevY;  tp[base + 2] = prevZ
        tp[base + 3] = wx;     tp[base + 4] = wy;     tp[base + 5] = wz
        tc[base]     = prevFR; tc[base + 1] = prevFG; tc[base + 2] = prevFB
        tc[base + 3] = fr;     tc[base + 4] = fg;     tc[base + 5] = fb
        ti++
        prevX = wx; prevY = wy; prevZ = wz
        prevFR = fr; prevFG = fg; prevFB = fb
      }
    }

    if (replayCount.current) replayCount.current.textContent = di + (di === TL_MAX_AC ? '+' : '') + ' aircraft'
    sceneRef.current?.invalidate()
    dotGeo.setDrawRange(0, di)
    dotGeo.attributes.position.needsUpdate = true
    dotGeo.attributes.color.needsUpdate    = true
    trailGeo.setDrawRange(0, ti * 2)   // ti segments × 2 vertices each
    trailGeo.attributes.position.needsUpdate = true
    trailGeo.attributes.color.needsUpdate    = true
  }, [])  // all inputs via refs — no deps needed

  const installReplay = useCallback(data => {
    setReplayTracks(data.tracks)
    tlDataRef.current = data
    tlCurrentDtRef.current = data.first
    setReplayLabel(data.label)
    Object.assign(tlScrubberRef.current, { min: data.first, max: data.last, value: data.first })
    tlTimeLabelRef.current.textContent = tlFormatTime(data.start_ts, data.first)
    renderTlFrame(data.first)
  }, [renderTlFrame])

  // ── Timelapse: RAF animation loop ────────────────────────────────────
  const tlAnimate = useCallback((rafTs) => {
    if (!tlPlayingRef.current) return
    const data = tlDataRef.current
    if (!data) return

    if (tlLastRafRef.current !== null) {
      const realDt = (rafTs - tlLastRafRef.current) / 1000
      const newDt  = tlCurrentDtRef.current + realDt * tlSpeedRef.current
      const maxDt = data.last
      tlCurrentDtRef.current = Math.min(newDt, maxDt)

      // Update scrubber and time label via direct DOM (avoids React re-renders at 60fps)
      if (tlScrubberRef.current)
        tlScrubberRef.current.value = String(tlCurrentDtRef.current)
      if (tlTimeLabelRef.current)
        tlTimeLabelRef.current.textContent = tlFormatTime(data.start_ts, tlCurrentDtRef.current)

      renderTlFrame(tlCurrentDtRef.current)

      if (tlCurrentDtRef.current >= maxDt) {
        // End reached — pause 1.5 s then loop.  In live mode, silently refresh
        // the hires buffer first so each loop plays the latest accumulated data.
        tlLastRafRef.current = null
        if (tlRafRef.current) { cancelAnimationFrame(tlRafRef.current); tlRafRef.current = null }
        restartRef.current = setTimeout(async () => {
          if (!tlPlayingRef.current || !tlActiveRef.current) return
          if (tlIsLiveRef.current) {
            const controller = new AbortController()
            loopRef.current = controller
            const end = Math.floor(Date.now() / 1000)
            try {
              const response = await fetch(`/api/coverage/timelapse_hires?start_ts=${end-86400}&end_ts=${end}`,
                {signal:controller.signal})
              if (!response.ok) throw new Error('Refresh failed')
              const updated = replayWindow(await response.json())
              if (controller.signal.aborted) return
              if (!updated) throw new Error('Empty replay')
              installReplay(updated)
              setTlError(null)
            } catch {
              if (controller.signal.aborted) return
              setTlError('Refresh failed · repeating previous buffer')
            }
          }
          if (!tlPlayingRef.current || !tlActiveRef.current) return
          tlCurrentDtRef.current = tlDataRef.current.first
          tlLastRafRef.current = null
          tlRafRef.current = requestAnimationFrame(tlAnimate)
        }, 1500)
        return
      }
    }
    tlLastRafRef.current = rafTs
    tlRafRef.current = requestAnimationFrame(tlAnimate)
  }, [renderTlFrame, installReplay])

  // ── Timelapse: activate / deactivate ────────────────────────────────
  useEffect(() => {
    const ref = sceneRef.current
    if (!ref) return

    tlActiveRef.current = tlActive

    if (tlActive) {
      // Hide static point cloud and live trails while timelapse is active
      if (ref.pointsObj)   ref.pointsObj.visible   = false
      if (ref.trailsObj)   ref.trailsObj.visible   = false
      if (ref.liveDotsObj) ref.liveDotsObj.visible = false

      // Build pre-allocated geometries and add to scene
      const dotPositions   = new Float32Array(TL_MAX_AC * 3)
      const dotColors      = new Float32Array(TL_MAX_AC * 3)
      // 2 vertices per segment (LineSegments), so 2× the dot count
      const trailPositions = new Float32Array(TL_MAX_TRAIL_DOTS * 2 * 3)
      const trailColors    = new Float32Array(TL_MAX_TRAIL_DOTS * 2 * 3)

      const dotGeo = new THREE.BufferGeometry()
      dotGeo.setAttribute('position', new THREE.BufferAttribute(dotPositions, 3))
      dotGeo.setAttribute('color',    new THREE.BufferAttribute(dotColors,    3))
      dotGeo.setDrawRange(0, 0)

      const trailGeo = new THREE.BufferGeometry()
      trailGeo.setAttribute('position', new THREE.BufferAttribute(trailPositions, 3))
      trailGeo.setAttribute('color',    new THREE.BufferAttribute(trailColors,    3))
      trailGeo.setDrawRange(0, 0)

      const dotsObj = new THREE.Points(dotGeo, new THREE.PointsMaterial({
        size: 5, vertexColors: true, sizeAttenuation: false,
      }))
      const trailsObj = new THREE.LineSegments(trailGeo, new THREE.LineBasicMaterial({
        vertexColors: true,
      }))
      ref.replayDotsObj = dotsObj
      dotsObj.frustumCulled = trailsObj.frustumCulled = false
      ref.scene.add(dotsObj)
      ref.scene.add(trailsObj)
      tlGeosRef.current = { dotGeo, trailGeo, dotsObj, trailsObj }
    } else {
      // Stop playback and dispose scene objects
      ref.replayDotsObj = null
      tlPlayingRef.current = false
      setTlPlaying(false)
      if (tlRafRef.current) { cancelAnimationFrame(tlRafRef.current); tlRafRef.current = null }
      tlLastRafRef.current = null
      tlDataRef.current    = null
      setReplayTracks(null)
      tlCurrentDtRef.current = 0
      const g = tlGeosRef.current
      if (g) {
        ref.scene.remove(g.dotsObj);  g.dotGeo.dispose();   g.dotsObj.material.dispose()
        ref.scene.remove(g.trailsObj); g.trailGeo.dispose(); g.trailsObj.material.dispose()
        tlGeosRef.current = null
      }
      // Restore static and live visibility
      if (ref.pointsObj)   ref.pointsObj.visible   = true
      if (ref.trailsObj)   ref.trailsObj.visible   = true
      if (ref.liveDotsObj) ref.liveDotsObj.visible = true
    }
  }, [tlActive])  // eslint-disable-line react-hooks/exhaustive-deps

  // ── Timelapse: start / stop RAF when tlPlaying changes ───────────────
  useEffect(() => {
    tlPlayingRef.current = tlPlaying
    if (tlPlaying) {
      tlLastRafRef.current = null
      tlRafRef.current = requestAnimationFrame(tlAnimate)
    } else {
      if (tlRafRef.current) { cancelAnimationFrame(tlRafRef.current); tlRafRef.current = null }
    }
    return () => {
      tlPlayingRef.current = false
      loopRef.current?.abort()
      clearTimeout(restartRef.current)
      cancelAnimationFrame(tlRafRef.current)
    }
  }, [tlPlaying, tlAnimate])

  // ── Timelapse: shared fetch helper ───────────────────────────────────
  const _fetchTl = useCallback((url) => {
    setTlLoading(true)
    setTlError(null)
    setTlPlaying(false)
    tlPlayingRef.current = false
    tlCurrentDtRef.current = 0
    requestRef.current?.abort()
    const controller = new AbortController()
    requestRef.current = controller
    tlDataRef.current = null
    setReplayTracks(null)
    setReplayLabel('')
    if (replayCount.current) replayCount.current.textContent = ''
    if (tlTimeLabelRef.current) tlTimeLabelRef.current.textContent = '--:-- UTC'
    const geometry = tlGeosRef.current
    geometry?.dotGeo.setDrawRange(0, 0)
    geometry?.trailGeo.setDrawRange(0, 0)
    sceneRef.current?.invalidate()
    fetch(url, {signal:controller.signal})
      .then(r => { if (!r.ok) throw new Error('HTTP ' + r.status); return r.json() })
      .then(raw => {
        if (controller.signal.aborted) return
        const data = replayWindow(raw)
        if (!data) throw new Error('No replay positions in this window')
        installReplay(data)
      })
      .catch(e => { if (!controller.signal.aborted) setTlError(e.message) })
      .finally(() => { if (!controller.signal.aborted) setTlLoading(false) })
  }, [installReplay])

  // Load high-resolution data for the last 24 hours (in-memory buffer)
  const loadHires = useCallback(() => {
    setTlIsLive(true)
    tlIsLiveRef.current = true
    const end   = Math.floor(Date.now() / 1000)
    const start = end - 86400
    _fetchTl(`/api/coverage/timelapse_hires?start_ts=${start}&end_ts=${end}`)
  }, [_fetchTl])

  // Load historical data from the DB for the selected date
  const loadHistorical = useCallback(() => {
    setTlIsLive(false)
    tlIsLiveRef.current = false
    const start = Math.floor(new Date(tlDate + 'T00:00:00Z').getTime() / 1000)
    const end   = start + 86400
    _fetchTl(`/api/coverage/timelapse?start_ts=${start}&end_ts=${end}`)
  }, [tlDate, _fetchTl])

  // Auto-load hires when timelapse is activated
  useEffect(() => {
    if (tlActive) loadHires()
    else setReplayLabel('')
    return () => requestRef.current?.abort()
  }, [tlActive, loadHires])

  const replayNames = useMemo(() => replayTracks ? rankNames(matchingTracks(replayTracks, filters)) : NO_NAMES,
    [replayTracks, filters])

  useEffect(() => {
    tlOperatorsRef.current = replayNames.operators
    tlTypeCodesRef.current = replayNames.typeCodes
    if (tlActive) renderTlFrame(tlCurrentDtRef.current)
  }, [filters, replayNames, colorMode, sceneVersion, tlActive, renderTlFrame])

  // ── Timelapse: scrubber seek ─────────────────────────────────────────
  const handleScrub = useCallback((e) => {
    tlCurrentDtRef.current = parseFloat(e.target.value)
    const data = tlDataRef.current
    if (data && tlTimeLabelRef.current)
      tlTimeLabelRef.current.textContent = tlFormatTime(data.start_ts, tlCurrentDtRef.current)
    if (!tlPlayingRef.current) renderTlFrame(tlCurrentDtRef.current)
  }, [renderTlFrame])

  // Use one timestamp for adjacent periods. Fetch sequentially to limit database load.
  useEffect(() => {
    setHistory(null)
    setPrevious(null)
    setError(null)
    setLoadingPhase(null)
    if (!needsPoints) return
    const controller = new AbortController()
    const { signal } = controller
    const params = coverageParams(filters, days, maxPoints)
    if (compare && periodEnd) params.set('anchor_ts', Math.floor(Date.parse(periodEnd + 'T00:00:00Z') / 1000))
    async function readWindow(offset) {
      params.set('offset_days', offset)
      const response = await fetch('/api/coverage/points?' + params, {signal})
      if (!response.ok) throw new Error(await responseError(response))
      return response.json()
    }
    setLoadingPhase('fetching')
    const timer = setTimeout(async () => {
      try {
        const current = await readWindow(0)
        if (signal.aborted) return
        if (current.anchor_ts) params.set('anchor_ts', current.anchor_ts)
        const prior = compare ? await readWindow(days) : null
        if (signal.aborted) return
        setHistory(current)
        setPrevious(prior?.points ?? null)
      } catch (err) {
        if (!signal.aborted) setError(err.message)
      } finally {
        if (!signal.aborted) setLoadingPhase(null)
      }
    }, 250)
    return () => { clearTimeout(timer); controller.abort() }
  }, [needsPoints, compare, filters, days, maxPoints, refresh, periodEnd])

  useEffect(() => {
    const ref = sceneRef.current
    if (!ref) return
    ref.historyPoints = history?.points
    if (!history?.points.length || !needsPoints) return
    const obj = buildPoints(history.points, colorMode, altScaleRef.current, curveModeRef.current)
    ref.pointsObj = obj
    ref.scene.add(obj)
    return () => {
      ref.scene.remove(obj)
      obj.geometry.dispose()
      obj.material.dispose()
      ref.pointsObj = null
    }
  }, [history, colorMode, needsPoints, sceneVersion])

  useEffect(() => {
    const ref = sceneRef.current
    if (!ref?.pointsObj) return
    const n = history.points.length
    ref.pointsObj.material.opacity = opacity
    ref.pointsObj.material.size = pointSize || (n < 500 ? 4 : n < 3000 ? 2.5 : 1.5)
    ref.invalidate()
  }, [history, colorMode, needsPoints, sceneVersion, opacity, pointSize])

  // Flight paths: every position in the period. Filters apply in the browser.
  // Long periods load a day at a time, so no single request is large.
  useEffect(() => {
    setPathData({})
    if (!needsPaths) return
    const controller = new AbortController()
    const { signal } = controller
    const windows = pathWindows(Math.floor(Date.now() / 1000), pathHours)
    async function load() {
      const tracks = []
      for (const [i, [start, end]] of windows.entries()) {
        setPathData({ loading: 'Fetching flight paths…' + (windows.length > 1 ? ` day ${i + 1} of ${windows.length}` : '') })
        const response = await fetch(`/api/coverage/timelapse?start_ts=${start}&end_ts=${end}`, { signal })
        if (!response.ok) throw new Error(await responseError(response))
        const data = replayWindow(await response.json())
        if (signal.aborted) return
        for (const track of data?.tracks ?? []) tracks.push(track)
      }
      setPathData({ tracks })
    }
    load().catch(e => { if (!signal.aborted) setPathData({ error: e.message }) })
    return () => controller.abort()
  }, [needsPaths, pathHours, refresh])

  const paths = useMemo(() => pathData.tracks ? pathSegments(pathData.tracks, filters) : [], [pathData, filters])
  const pathNames = useMemo(() => rankNames(paths.map(p => p.track)), [paths])
  const density = useMemo(() => groundDensity(paths, DENSITY_CELL_NM), [paths])
  const pathAircraft = useMemo(() => new Set(paths.map(p => p.track.icao)).size, [paths])

  // Add an object to the scene for as long as the effect that built it is current.
  const mountObject = useCallback((key, obj) => {
    const ref = sceneRef.current
    if (!ref || !obj) return
    ref[key] = obj
    ref.scene.add(obj)
    return () => {
      ref.scene.remove(obj)
      obj.geometry.dispose()
      obj.material.dispose()
      ref[key] = null
    }
  }, [])

  useEffect(() => mountObject('pathsObj',
    buildPaths(paths, density, colorMode, pathNames.operators, pathNames.typeCodes, altScaleRef.current, curveModeRef.current)),
  [paths, density, colorMode, pathNames, sceneVersion, mountObject])

  useEffect(() => mountObject('shadowObj',
    showShadow ? buildShadow(density, altScaleRef.current, curveModeRef.current) : null),
  [density, showShadow, sceneVersion, mountObject])

  useEffect(() => {
    const ref = sceneRef.current
    if (!ref?.pathsObj) return
    ref.pathsObj.material.opacity = opacity
    ref.pathsObj.material.linewidth = lineWidth
    ref.invalidate()
  }, [paths, density, colorMode, pathNames, sceneVersion, opacity, lineWidth])

  useEffect(() => {
    if (!analysis || !history) setEnvelope([])
  }, [analysis, history])

  // ── Backfill trailsRef from hires buffer on first load ──────────────
  // Pre-populates trails so the live view shows history from server start,
  // not just from when this browser tab was opened.
  // Retries once after 5 s in case the buffer is still warming up at startup.
  useEffect(() => {
    if (!needsLive) return
    const controller = new AbortController()
    let retryId = null

    function applyHires(data, start) {
      if (!data?.tracks?.length) return 0
      const trails = trailsRef.current
      let count = 0
      for (const track of data.tracks) {
        if (!track.points?.length) continue
        count++
        const pts = track.points.map(([dt, bearing, range, alt, source]) => ({
          bearing,
          range,
          alt,
          ts:          start + dt,
          military:    track.military,
          mlat:        Boolean(source ?? track.mlat),
          interesting: track.interesting,
          acas:        false,
          type_code:   track.type_code,
          type_category: null,
          operator:    track.operator,
          lat:         null,
          lon:         null,
        }))
        const live = trails[track.icao]
        if (!live?.length) {
          trails[track.icao] = pts.slice(-maxTrailPtsRef.current)
        } else {
          const liveStart = live[0].ts
          const historical = pts.filter(p => p.ts < liveStart)
          if (historical.length) {
            const merged = [...historical, ...live]
            trails[track.icao] = merged.slice(-maxTrailPtsRef.current)
          }
        }
      }
      if (count) setBackfill(v => v + 1)
      return count
    }

    function doFetch() {
      const end   = Math.floor(Date.now() / 1000)
      const start = end - 3600
      return fetch(`/api/coverage/timelapse_hires?start_ts=${start}&end_ts=${end}`, {signal:controller.signal})
        .then(r => r.ok ? r.json() : null)
        .then(data => applyHires(data, start))
        .catch(() => 0)
    }

    doFetch().then(count => {
      if (!controller.signal.aborted && count === 0) {
        retryId = setTimeout(() => doFetch(), 5000)
      }
    })

    return () => { controller.abort(); clearTimeout(retryId) }
  }, [needsLive])

  // ── Accumulate live aircraft trails ─────────────────────────────────
  useEffect(() => {
    const ref = sceneRef.current
    if (!ref) return

    // Hide any old positions as soon as the feed becomes unavailable.
    if (!needsLive || !connected || stale) {
      ref.liveDotIcaos = []
      if (ref.trailsObj)   { ref.scene.remove(ref.trailsObj);   ref.trailsObj.geometry.dispose();   ref.trailsObj.material.dispose();   ref.trailsObj = null }
      if (ref.liveDotsObj) { ref.scene.remove(ref.liveDotsObj); ref.liveDotsObj.geometry.dispose(); ref.liveDotsObj.material.dispose(); ref.liveDotsObj = null }
      return
    }


    const trails = trailsRef.current

    // Remove departed aircraft
    const activeSet = new Set(aircraft.filter(ac => ac.bearing_deg != null && ac.range_nm != null &&
      ac.altitude != null && (ac.pos_global || isMlatPosition(ac) || ac.pos_confident) &&
      (ac.last_pos_age == null || ac.last_pos_age <= MAX_TRAIL_GAP_S)).map(ac => ac.icao))
    for (const icao of Object.keys(trails)) {
      if (!activeSet.has(icao)) delete trails[icao]
    }

    // Append new positions
    const nowS = Date.now() / 1000
    for (const ac of aircraft) {
      if (!activeSet.has(ac.icao)) continue
      if (!trails[ac.icao]) trails[ac.icao] = []
      const trail = trails[ac.icao]
      const mlatPosition = isMlatPosition(ac)

      const last = trail.at(-1)
      if (last && last.alt === ac.altitude && !!last.mlat === mlatPosition &&
          last.military === ac.military && last.operator === ac.operator && last.type_code === ac.type_code &&
          last.type_category === ac.type_category && last.interesting === ac.interesting &&
          last.acas === ac.acas_ra_active &&
          Math.abs(last.bearing - ac.bearing_deg) < 0.05 &&
          Math.abs(last.range   - ac.range_nm)    < 0.05) continue

      // Hard break on reacquisition jumps so we never stitch unrealistic lines.
      if (last) {
        const dt = nowS - last.ts
        const distNm = haversineNm(last.lat, last.lon, ac.lat, ac.lon)
        const impliedSpeedKt = dt > 0 && distNm != null ? (distNm / dt) * 3600 : 0
        const sourceSwitched = !!last.mlat !== mlatPosition
        if (dt <= 0
            || dt > MAX_TRAIL_GAP_S
            || impliedSpeedKt > MAX_TRAIL_IMPLIED_SPEED_KT
            || (sourceSwitched && distNm != null && distNm > MAX_SOURCE_SWITCH_JUMP_NM)) {
          trail.length = 0
        }
      }

      trail.push({
        bearing:       ac.bearing_deg,
        range:         ac.range_nm,
        alt:           ac.altitude,
        lat:           ac.lat,
        lon:           ac.lon,
        ts:            nowS,
        military:      ac.military,
        mlat:          mlatPosition,
        interesting:   ac.interesting,
        acas:          ac.acas_ra_active,
        type_code:     ac.type_code,
        type_category: ac.type_category,
        operator:      ac.operator,
      })
      if (trail.length > maxTrailPtsRef.current) trail.splice(0, trail.length - maxTrailPtsRef.current)
    }

    const filteredTrails = _filterTrails(trails, filters, maxTrailPts)
    ref.liveDotIcaos = Object.keys(filteredTrails)
    const visible = Object.entries(filteredTrails).map(([icao, pts]) => ({ ...pts.at(-1), icao }))
    const mlat = visible.filter(p => p.mlat).length
    setLiveStats(visible.length ? `${visible.length} live · ${visible.length - mlat} direct · ${mlat} MLAT` : 'No matching live positions')
    const ops = extendPalette(operators, topNames(visible, 'operator', Infinity))
    const codes = extendPalette(typeCodes, topNames(visible, 'type_code', Infinity))
    if (ops !== operators) setOperators(ops)
    if (codes !== typeCodes) setTypeCodes(codes)
    const args = [filteredTrails, colorMode, ops, codes, altScaleRef.current, curveModeRef.current]
    updateLiveLayer(ref, 'trailsObj', buildTrails(...args))
    const dots = buildLiveDots(...args)
    if (dots) dots.material.size = dotSize
    updateLiveLayer(ref, 'liveDotsObj', dots)
    ref.invalidate()
  }, [aircraft, needsLive, connected, stale, colorMode, filters, sceneVersion, operators, typeCodes, maxTrailPts, backfill, dotSize])

  // Colour slots go to the most common names among the filtered results. Live
  // aircraft then take any free slots. This must stay below the live effect:
  // its reset has to win over names that effect extends from the old filters.
  const pointNames = useMemo(() => history
    ? { operators: history.operators ?? [], typeCodes: history.type_codes ?? [] } : NO_NAMES, [history])
  const names = tlActive ? replayNames : needsPaths ? pathNames : needsPoints ? pointNames : NO_NAMES
  useEffect(() => {
    setOperators(names.operators)
    setTypeCodes(names.typeCodes)
  }, [names, filters])

  const toggleCoastline = useCallback(() => {
    const v = !showCoastlineRef.current
    showCoastlineRef.current = v
    setShowCoastline(v)
    const ref = sceneRef.current
    if (ref?.coastlineObj) ref.coastlineObj.visible = v
  }, [])

  const toggleAirportsLarge = useCallback(() => {
    const v = !showAirportsLargeRef.current
    showAirportsLargeRef.current = v
    setShowAirportsLarge(v)
    const ref = sceneRef.current
    if (ref?.airportsLargeObj) ref.airportsLargeObj.visible = v
  }, [])

  const toggleAirportsMedium = useCallback(() => {
    const v = !showAirportsMediumRef.current
    showAirportsMediumRef.current = v
    setShowAirportsMedium(v)
    const ref = sceneRef.current
    if (ref?.airportsMediumObj) ref.airportsMediumObj.visible = v
  }, [])

  const setTlSpeedAndRef = useCallback((s) => {
    tlSpeedRef.current = s
    setTlSpeed(s)
  }, [])

  const resetCamera = useCallback(() => {
    const ref = sceneRef.current
    if (!ref) return
    ref.camera.position.set(0, 90, 260)
    ref.controls.target.set(0, 25, 0)
    ref.controls.update()
  }, [])

  // ── Load full operator + type code lists once for autocomplete datalists ─
  useEffect(() => {
    fetch('/api/history/heatmap/options')
      .then(r => r.json())
      .then(d => setOptions({operator:d.operators?.sort(), type:d.types?.sort()}))
      .catch(() => {})
  }, [])

  const toggleDrawer = name => setDrawer(current => current === name ? '' : name)
  const openAnalysis = name => {
    setAnalysis(analysis === name ? '' : name)
    setTlActive(false)
    setHistoryStyle('dots')
    if (showMode === 'live') setShowMode('both')
  }

  const loadingMsg = loadingPhase ? 'Fetching positions…' : pathData.loading
  const historyError = error || pathData.error

  return (
    <section className={styles.page}>
      <div className={styles.toolbar}>
        <h2 className={styles.title}>3D Coverage</h2>
        {['Analyse','Compare'].map(name => <button key={name} className={analysis === name ? styles.btnActive : styles.btn}
          onClick={() => openAnalysis(name)}>{name}</button>)}
        <button className={tlActive ? styles.btnActive : styles.btn}
          onClick={() => { setAnalysis(''); setTlActive(v => !v) }}>Timelapse</button>
        {!tlActive && <select aria-label="Visible layers" value={showMode}
          onChange={e => { setShowMode(e.target.value); if (e.target.value === 'live') setAnalysis('') }}>
          <option value="both">Both</option><option value="history">History</option><option value="live">Live</option>
        </select>}
        {needsHistory && <select aria-label="History style" value={historyStyle}
          onChange={e => { setHistoryStyle(e.target.value); if (e.target.value === 'paths') setAnalysis('') }}>
          <option value="paths">Flight paths</option><option value="dots">Dots</option>
        </select>}
        {needsPaths && <select aria-label="Flight path period" value={pathHours} onChange={e => setPathHours(+e.target.value)}>
          {PATH_PERIODS.map(p => <option key={p.hours} value={p.hours}>{p.label}</option>)}
        </select>}
        {needsPoints && <>
          <select aria-label="History period" value={days} onChange={e => setDays(+e.target.value)}>
            {DAY_OPTIONS.map(d => <option key={d.value} value={d.value}>{d.label}</option>)}
          </select>
          <select aria-label="Point budget" value={maxPoints} onChange={e => setMaxPoints(+e.target.value)}>
            {MAX_POINT_OPTIONS.map(n => <option key={n} value={n}>{n/1000}k points</option>)}
          </select>
          {compare && <label>End UTC <input type="date" className={styles.tlDate}
            max={new Date().toISOString().slice(0,10)} value={periodEnd}
            onChange={e => setPeriodEnd(e.target.value)}/></label>}
        </>}
        {needsHistory && <button className={styles.btn} onClick={() => setRefresh(v => v+1)}>Refresh</button>}
        <select aria-label="Colour" value={colorMode} onChange={e => setColorMode(e.target.value)}>
          <option value="type_group">By type</option><option value="type_code">By type code</option>
          <option value="altitude">By altitude</option><option value="operator">By operator</option><option value="tag">By tag</option><option value="source">By source</option>
        </select>
        {['Filters','Layers','View'].map(name => <button key={name} aria-expanded={drawer === name}
          className={drawer === name ? styles.btnActive : styles.btn} onClick={() => toggleDrawer(name)}>{name}</button>)}
      </div>
      <CoverageFilters open={drawer === 'Filters'} filters={filters} setFilters={setFilters} options={options}/>
      {drawer === 'View' && <div className={styles.drawer}>
        {['Top','North','Side','Fit'].map(name => <button key={name} className={styles.btn} disabled={receiverView}
          onClick={() => preset(name)}>{name}</button>)}
        <button className={receiverView ? styles.btnActive : styles.btn} onClick={() => setReceiverView(v => !v)}>Receiver</button>
        <button className={styles.btn} onClick={() => { setReceiverView(false); resetCamera() }}>Reset view</button>
        <button className={styles.btn} onClick={e => document.fullscreenElement ? document.exitFullscreen()
          : e.currentTarget.closest('section').requestFullscreen?.()}>Fullscreen</button>
        <span>Drag to rotate · scroll to zoom · right-drag to pan</span>
      </div>}
      {drawer === 'Layers' && <div className={styles.drawer}>
        <button className={showCoastline ? styles.btnActive : styles.btn} onClick={toggleCoastline}>Coastline</button>
        <button className={showAirportsLarge  ? styles.btnActive : styles.btn} onClick={toggleAirportsLarge}>Airports</button>
        <button className={showAirportsMedium ? styles.btnActive : styles.btn} onClick={toggleAirportsMedium}>Medium airports</button>
        <div className={styles.sep} />

        {/* Terrain — hidden when TERRAIN_ENABLED=false on the server */}
        {terrainEnabled && (<>
          <button className={showTerrain ? styles.btnActive : styles.btn}
            onClick={() => setShowTerrain(v => !v)}>Terrain</button>
          {showTerrain && (<>
            <button className={terrainWire ? styles.btnActive : styles.btn}
              onClick={() => setTerrainWire(v => !v)}>Wire</button>
            <button className={terrainHiRes ? styles.btnActive : styles.btn}
              onClick={() => setTerrainHiRes(v => !v)}>Hi-res</button>
          </>)}
        </>)}
        <div className={styles.sep} />

        {/* Curved Earth */}
        <button className={curveMode ? styles.btnActive : styles.btn}
          onClick={() => {
            const next = !curveMode
            setCurveMode(next)
            bumpScene(altScaleRef.current, next)
          }}>Curved</button>
        <div className={styles.sep} />

        {/* Altitude scale slider */}
        <span className={styles.sliderLabel}>Alt ×{altScale}</span>
        <input type="range" className={styles.sceneSlider}
          min="1" max="20" step="1" value={altScale}
          onChange={e => {
            const v = +e.target.value
            setAltScale(v)
            bumpScene(v, curveModeRef.current)
          }} />

        <div className={styles.sep} />

        {needsLive && <>
        <span className={styles.sliderLabel}>Trail</span>
        <select className={styles.select} value={maxTrailPts} onChange={e => {
          const v = parseInt(e.target.value, 10)
          setMaxTrailPts(v)
          maxTrailPtsRef.current = v
        }}>
          {TRAIL_OPTS.map(o => <option key={o.pts} value={o.pts}>{o.label}</option>)}
        </select>

        </>}
        {needsHistory && <>
          {needsPaths && <button className={showShadow ? styles.btnActive : styles.btn}
            onClick={() => setShowShadow(v => !v)}>Ground shadow</button>}
          {needsPaths && <label>Line width <input type="range" min="1" max="5" step="0.5" value={lineWidth} onChange={e => setLineWidth(+e.target.value)}/></label>}
          {needsPoints && <label>Points {pointSize || 'auto'} <input type="range" min="0" max="8" value={pointSize} onChange={e => setPointSize(+e.target.value)}/></label>}
          <label>Opacity <input type="range" min="0.1" max="1" step="0.1" value={opacity} onChange={e => setOpacity(+e.target.value)}/></label>
        </>}
        {needsLive && <label>Live dots <input type="range" min="2" max="12" value={dotSize} onChange={e => setDotSize(+e.target.value)}/></label>}
      </div>}

      {tlActive && (
        <div className={styles.tlBar}>
          <button className={tlIsLive ? styles.btnActive : styles.tlBtn}
            onClick={loadHires} disabled={tlLoading}>
            {tlLoading && tlIsLive ? '…' : 'Recent buffer'}
          </button>
          <div className={styles.sep} />
          <input
            type="date"
            className={styles.tlDate}
            value={tlDate}
            max={new Date().toISOString().slice(0, 10)}
            min={(() => { const d = new Date(); d.setDate(d.getDate() - 89); return d.toISOString().slice(0, 10) })()}
            onChange={e => setTlDate(e.target.value)}
          />
          <button className={styles.tlBtn} onClick={loadHistorical} disabled={tlLoading || !tlDate}>
            {tlLoading && !tlIsLive ? '…' : 'Load date'}
          </button>
          <div className={styles.sep} />
          <button
            className={styles.tlBtn}
            onClick={() => setTlPlaying(v => !v)}
            disabled={!tlDataRef.current || tlLoading} aria-label={tlPlaying ? 'Pause' : 'Play'}
          >{tlPlaying ? '⏸' : '▶'}</button>
          <input
            type="range" className={styles.tlScrubber}
            ref={tlScrubberRef}
            min="0" max="86400" step="1" defaultValue="0"
            onChange={handleScrub}
          />
          <span className={styles.tlTime} ref={tlTimeLabelRef}>--:-- UTC</span>
          <div className={styles.sep} />
          {TL_SPEEDS.map(s => (
            <button key={s} className={tlSpeed === s ? styles.btnActive : styles.btn}
              onClick={() => setTlSpeedAndRef(s)}>{s}×</button>
          ))}
          {tlError && <span className={styles.tlError}>{tlError}</span>}
        </div>
      )}

      <div className={styles.meta} role="status">
        {tlActive ? <>{replayLabel} <span ref={replayCount}/></> : <>
          {needsPaths && pathData.tracks && <span>{paths.length
            ? `${pathAircraft.toLocaleString()} aircraft · ${paths.length.toLocaleString()} track pieces · last ${PATH_PERIODS.find(p => p.hours === pathHours).label}`
            : 'No matching flight paths'}</span>}
          {needsPoints && history && <span>{history.points.length.toLocaleString()} of {(history.total ?? history.points.length).toLocaleString()} positions
            {history.total > history.points.length && ' · sampled'}
            {!history.points.length && ' · no matching history'}</span>}
          {needsLive && <span>{!connected ? 'Live feed disconnected' : stale ? 'Live feed stale · positions hidden' : liveStats}</span>}
        </>}
        {drawer === 'Layers' && <>
          {layerWarnings.coast && showCoastline && <span>Coastline unavailable</span>}
          {layerWarnings.large_airport && showAirportsLarge && <span>No large airports available</span>}
          {layerWarnings.medium_airport && showAirportsMedium && <span>No medium airports available</span>}
        </>}
        {terrainError && <span>{terrainError}</span>}
      </div>
      <div className={styles.workspace}>
      <div className={styles.canvasWrap} ref={mountRef}>
        {hover && !tlActive && <div className={styles.hover}>{hover}</div>}
        {(loadingMsg || historyError) && (
          <div className={styles.overlay}>
            {historyError ? <RequestState resource={{ error: historyError, retry: () => setRefresh(v => v + 1) }} name="coverage" /> : (
              <div className={styles.loadingBox}>
                <div className={styles.spinner} />
                <span>{loadingMsg}</span>
              </div>
            )}
          </div>
        )}

        {terrainLoading && (
          <div className={styles.terrainBadge}>
            <div className={styles.terrainSpinner} />
            <span>{terrainHiRes
              ? 'Building hi-res terrain — first run may take several minutes…'
              : 'Loading terrain…'}
            </span>
          </div>
        )}

        {/* 2D compass rose — top-right. The inner ring rotates with camera azimuth
            via compassRef (direct DOM, not React state). N stays aligned with scene North. */}
        <div className={styles.compass} aria-hidden="true">
          <div className={styles.compassInner} ref={compassRef}>
            <span className={styles.compassN}>N</span>
            <span className={styles.compassE}>E</span>
            <span className={styles.compassS}>S</span>
            <span className={styles.compassW}>W</span>
            <div className={styles.compassNeedle} />
          </div>
        </div>
      </div>
      {analysis && history && <aside className={styles.analysis}>
        <CoverageAnalysis points={history.points} previous={previous} endDate={compare && periodEnd} terrain={terrain} days={days} onEnvelope={setEnvelope}/>
      </aside>}
      </div>
      <CoverageLegend mode={colorMode} operators={operators} typeCodes={typeCodes}
        altScale={altScale} curveMode={curveMode} onSelect={changes => setFilters(changes)}/>
    </section>
  )
}
