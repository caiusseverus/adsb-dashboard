import { useEffect, useLayoutEffect, useRef, useState } from 'react'
import { bearingDeg, haversineNm } from '../utils/geo'
import { advanceFieldClock, MESSAGE_FIELD_RENDER_HOLDBACK_US } from '../utils/messageField'
import { beamBearingDeg } from '../utils/radarList'
import { residualTiming } from '../utils/verification'
import styles from './VerificationField.module.css'

const RAD = Math.PI / 180
const KM = 1.852 // in a nautical mile
const FLASH_US = 1_400_000 // how long a reply stays in the simple view: well under a turn, so the next one is seen to arrive
const BURST_US = 250_000
const INITIAL = { x: 0, y: 0, zoom: 1 }
const SCALES = {
  timing: [['#67bfff', 'Early'], ['#edfafb', 'Within ±1°'], ['#ff8171', 'Late'], ['#b0a8b9', 'Opposite (180°)']],
  agreement: [['#5fe1ad', '≤1°'], ['#fee282', '1–3°'], ['#ffab63', '3–6°'], ['#ff716e', '>6°']],
}

function pointColour(event, mode) {
  // The simple view: the colour of the radar answered, or grey where no shown beam explains the reply.
  if (mode === 'given') return event.colour ?? '#a3b0c0'
  if (event.status === 'unassessed') return '#96a2b2'
  if (event.status === 'ambiguous') return '#f6d1ff'
  if (mode === 'radar') return event.match?.radar.colour && event.status === 'unique' ? event.match.radar.colour : '#96a2b2'
  const error = event.match?.error
  if (!Number.isFinite(error)) return '#96a2b2'
  const abs = Math.abs(error)
  const direction = residualTiming(error)
  const index = mode === 'timing' ? (abs <= 1 ? 1 : direction === 'opposite' ? 3 : direction === 'early' ? 0 : 2)
    : abs <= 1 ? 0 : abs <= 3 ? 1 : abs <= 6 ? 2 : 3
  return SCALES[mode][index][0]
}

function polar(range, deg) {
  return { x: range * Math.sin(deg * RAD), y: -range * Math.cos(deg * RAD) }
}

function offset(origin, lat, lon) {
  return polar(haversineNm(origin.lat, origin.lon, lat, lon), bearingDeg(origin.lat, origin.lon, lat, lon))
}

function circle(ctx, x, y, radius) {
  ctx.beginPath()
  ctx.arc(x, y, radius, 0, 2 * Math.PI)
}

function prepare(canvas, width) {
  const pixels = Math.round(width * Math.min(3, window.devicePixelRatio || 1))
  if (canvas.width !== pixels || canvas.height !== pixels) canvas.width = canvas.height = pixels
  const ctx = canvas.getContext('2d')
  ctx.setTransform(pixels / width, 0, 0, pixels / width, pixels / 2, pixels / 2)
  return ctx
}

function drawGrid(ctx, radius, extent, view, metric) {
  ctx.save()
  ctx.font = '11px monospace'
  ctx.fillStyle = '#9eafc0'
  ctx.textAlign = 'center'
  ctx.textBaseline = 'middle'
  for (const [index, letter] of ['N', 'E', 'S', 'W'].entries()) {
    const { x, y } = polar(radius + 12, index * 90)
    ctx.fillText(letter, x, y)
  }
  circle(ctx, 0, 0, radius)
  ctx.strokeStyle = '#344459'
  ctx.stroke()
  ctx.clip()
  ctx.translate(view.x * radius, view.y * radius)
  ctx.strokeStyle = '#202d3b'
  for (let i = 0; i < 8; i++) {
    const end = polar(radius * (2 + Math.hypot(view.x, view.y)), i * 45)
    ctx.beginPath()
    ctx.moveTo(0, 0)
    ctx.lineTo(end.x, end.y)
    ctx.stroke()
  }
  ctx.textAlign = 'left'
  const distance = Math.hypot(view.x, view.y)
  for (let i = Math.max(1, Math.floor((distance - 1) * 4)); i <= (distance + 1) * 4; i++) {
    circle(ctx, 0, 0, radius * i / 4)
    ctx.stroke()
    ctx.fillText(metric ? `${Math.round(extent * KM * i / 4)} km` : `${Math.round(extent * i / 4)} nm`, 6, -radius * i / 4 + 8)
  }
  ctx.restore()
}

function drawSweep(ctx, markers, timeUs, radius) {
  ctx.clearRect(-radius - 20, -radius - 20, radius * 2 + 40, radius * 2 + 40)
  ctx.save()
  circle(ctx, 0, 0, radius)
  ctx.clip()
  for (const { radar, x, y } of markers) {
    const angle = beamBearingDeg(radar.beam, timeUs)
    if (angle == null) continue
    const length = radius + Math.hypot(x, y)
    ctx.save()
    ctx.translate(x, y)
    ctx.rotate(angle * RAD)
    ctx.fillStyle = ctx.strokeStyle = radar.colour
    ctx.globalAlpha = radar.beam.usable ? 0.13 : 0.05
    ctx.beginPath()
    ctx.moveTo(0, 0)
    ctx.lineTo(-length * 0.07, -length)
    ctx.lineTo(length * 0.07, -length)
    ctx.fill()
    ctx.globalAlpha = radar.beam.usable ? 0.85 : 0.38
    if (!radar.beam.usable) ctx.setLineDash([5, 5])
    ctx.lineWidth = 1.5
    ctx.beginPath()
    ctx.moveTo(0, 0)
    ctx.lineTo(0, -length)
    ctx.stroke()
    ctx.restore()
  }
  ctx.restore()
}

// Each reply lights up when it arrived and fades at once. On a beam that is followed properly that is
// as the beam passes the aircraft; if the timing is off, it is while the beam points elsewhere.
function drawFlashes(ctx, points, timeUs, mode) {
  ctx.save()
  for (const { x, y, event } of points) {
    const age = timeUs - event.arrival_us
    if (age < 0 || age > FLASH_US) continue
    ctx.fillStyle = pointColour(event, mode)
    if (age < BURST_US) {
      ctx.globalAlpha = 0.45 * (1 - age / BURST_US)
      circle(ctx, x, y, 11)
      ctx.fill()
    }
    ctx.globalAlpha = 1 - age / FLASH_US
    circle(ctx, x, y, 3.5)
    ctx.fill()
  }
  ctx.restore()
}

function drawMarker(ctx, { x, y, radar }, radius) {
  // Clamp only the label and dot. The moving beam always starts at the true site.
  const fraction = Math.min(1, (radius - 5) / Math.hypot(x, y))
  x *= fraction
  y *= fraction
  ctx.save()
  ctx.strokeStyle = ctx.fillStyle = radar.colour
  circle(ctx, x, y, 5)
  ctx.lineWidth = 2
  if (fraction < 1) ctx.stroke()
  else ctx.fill()
  ctx.font = 'bold 12px monospace'
  ctx.textAlign = x > 0 ? 'right' : 'left'
  ctx.textBaseline = 'middle'
  const labelX = x + (x > 0 ? -9 : 9)
  ctx.strokeStyle = '#0b0f15'
  ctx.lineWidth = 4
  ctx.strokeText(radar.label, labelX, y)
  ctx.fillText(radar.label, labelX, y)
  ctx.restore()
}

export default function VerificationField({ events, radars, receiver, nowUs, trailUs, liveView, centreId, mode, onInspect, simple = false }) {
  const step = simple ? 100 / KM : 100 // the range grows by this much

  const plot = useRef(null)
  const beams = useRef(null)
  const points = useRef([])
  const drag = useRef(null)
  const scene = useRef(null)
  const clock = useRef(null)
  const rangeNm = useRef(2 * step)
  const [size, setSize] = useState(0)
  const [view, setView] = useState(INITIAL)
  const [visible, setVisible] = useState(true)
  const [focus, setFocus] = useState(null)
  const centre = radars.find(r => String(r.id) === centreId)

  function resetView() {
    rangeNm.current = 2 * step
    setView({ ...INITIAL })
  }

  useEffect(resetView, [centreId])
  useEffect(() => {
    const resize = new ResizeObserver(([entry]) => setSize(entry.contentRect.width))
    const visibility = new IntersectionObserver(([entry]) => setVisible(entry.isIntersecting))
    resize.observe(plot.current)
    visibility.observe(plot.current)
    return () => { resize.disconnect(); visibility.disconnect() }
  }, [])

  useLayoutEffect(() => {
    if (!visible || size < 60) return
    const ctx = prepare(plot.current, size)
    ctx.clearRect(-size / 2, -size / 2, size, size)
    const sweep = prepare(beams.current, size)
    const radius = size / 2 - 18
    const origin = centre ?? receiver
    const positioned = [origin?.lat, origin?.lon].every(Number.isFinite)
    const animated = liveView && (simple || radars.some(r => r.beam)) && !matchMedia('(prefers-reduced-motion: reduce)').matches
    const presentedUs = animated && clock.current?.epoch === liveView.epoch
      ? clock.current?.renderNowUs ?? nowUs : nowUs
    const queued = []
    const flashes = []
    const samples = []
    let maximum = 0
    for (const event of events) {
      if (centre && ![event.latitude, event.longitude].every(Number.isFinite)) continue
      if (!centre && ![event.range_nm, event.bearing_deg].every(Number.isFinite)) continue
      const local = centre ? offset(centre, event.latitude, event.longitude) : polar(event.range_nm, event.bearing_deg)
      maximum = Math.max(maximum, Math.hypot(local.x, local.y))
      samples.push({ x: local.x, y: local.y, event })
    }
    // Expiring replies must not move the grid. Only expand in automatic view.
    if (view.zoom === 1 && !view.x && !view.y) {
      rangeNm.current = Math.max(rangeNm.current, Math.ceil(maximum / step) * step)
    }
    const extent = rangeNm.current / view.zoom
    const screen = ({ x, y }) => ({ x: radius * (view.x + x / extent), y: radius * (view.y + y / extent) })
    drawGrid(ctx, radius, extent, view, simple)
    points.current = []
    function paint({ x, y, event }, timeUs) {
      ctx.globalAlpha = Math.max(0.3, Math.min(1, 1 - 0.7 * (timeUs - event.arrival_us) / trailUs))
      ctx.fillStyle = ctx.strokeStyle = pointColour(event, mode)
      if (event.status === 'ambiguous') {
        ctx.fillRect(x - 3, y - 1, 6, 2)
        ctx.fillRect(x - 1, y - 3, 2, 6)
      } else if (event.status === 'miss') {
        circle(ctx, x, y, 2.5)
        ctx.stroke()
      } else {
        ctx.fillRect(x - 2, y - 2, 4, 4)
      }
    }
    // On long trails, paint the newest sample per two-pixel cell and category.
    // Keep every reply available to the inspector and evidence totals.
    const cells = samples.length > 1000 ? new Map() : null
    for (const sample of samples) {
      const { event } = sample
      const { x, y } = screen(sample)
      if (x * x + y * y > radius * radius) continue
      const point = { x, y, event }
      if (simple) {
        if (event.arrival_us > nowUs - FLASH_US - 1e6) flashes.push(point)
        continue
      }
      if (event.arrival_us > presentedUs) {
        if (animated) queued.push(point)
        continue
      }
      points.current.push(point)
      if (cells) {
        const key = [Math.round(x / 2), Math.round(y / 2), event.status, pointColour(event, mode)].join('/')
        const last = cells.get(key)
        if (!last || last.event.arrival_us < event.arrival_us) cells.set(key, point)
      }
    }
    for (const point of cells ? cells.values() : points.current) paint(point, presentedUs)
    ctx.globalAlpha = 1
    const inspected = points.current.find(point => point.event.arrival_us === focus)
    if (inspected) {
      ctx.strokeStyle = '#fff'
      circle(ctx, inspected.x, inspected.y, 7)
      ctx.stroke()
    }
    if (!centre || [receiver?.lat, receiver?.lon].every(Number.isFinite)) {
      const rx = screen(centre ? offset(centre, receiver.lat, receiver.lon) : { x: 0, y: 0 })
      if (Math.hypot(rx.x, rx.y) <= radius) {
        ctx.fillStyle = '#58a6ff'
        circle(ctx, rx.x, rx.y, 4)
        ctx.fill()
      }
    }
    const markers = positioned ? radars.map(radar => ({ radar, ...screen(offset(origin, radar.lat, radar.lon)) })) : []
    for (const marker of markers) drawMarker(ctx, marker, radius)
    let next = 0
    function reveal(timeUs) {
      while (next < queued.length && queued[next].event.arrival_us <= timeUs) {
        const point = queued[next++]
        if (timeUs - point.event.arrival_us > trailUs) continue
        points.current.push(point)
        paint(point, timeUs)
      }
      ctx.globalAlpha = 1
    }
    const drawBeams = timeUs => {
      drawSweep(sweep, markers, timeUs, radius)
      drawFlashes(sweep, flashes, timeUs, mode)
    }
    scene.current = { liveView, reveal, drawBeams }
    if (!animated || (!simple && !markers.length)) {
      drawBeams(nowUs)
    }
  }, [visible, size, view, events, centre, radars, receiver, nowUs, trailUs, liveView, mode, focus, simple, step])

  // One loop per visible live session. A packet replaces the scene without
  // drawing a second, out-of-phase frame or cancelling a scheduled paint.
  const animate = !!liveView && visible && size >= 60 && (simple || radars.some(r => r.beam))
  useEffect(() => {
    if (!animate || matchMedia('(prefers-reduced-motion: reduce)').matches) return
    let frame
    clock.current = null
    function draw(time) {
      const { reveal, drawBeams, liveView: current } = scene.current
      if (!current) return
      clock.current = advanceFieldClock(clock.current, current, time)
      const timeUs = clock.current?.renderNowUs ?? current.nowUs - MESSAGE_FIELD_RENDER_HOLDBACK_US
      reveal(timeUs)
      drawBeams(timeUs)
      frame = requestAnimationFrame(draw)
    }
    frame = requestAnimationFrame(draw)
    return () => cancelAnimationFrame(frame)
  }, [animate])

  function inspect(sample) {
    if (!sample || sample.event.arrival_us === focus) return
    setFocus(sample.event.arrival_us)
    onInspect(sample.event)
  }

  function pointer(event) {
    if (drag.current) {
      const { left, top, start } = drag.current
      const x = event.clientX - left
      const y = event.clientY - top
      if (Math.hypot(x, y) > 3 || drag.current.moved) {
        drag.current.moved = true
        setView({ ...start, x: start.x + x / (size / 2 - 18), y: start.y + y / (size / 2 - 18) })
      }
      return
    }
    const rect = plot.current.getBoundingClientRect()
    const x = event.clientX - rect.left - size / 2
    const y = event.clientY - rect.top - size / 2
    let nearest
    let distance = 13
    for (const point of points.current) {
      const d = Math.hypot(x - point.x, y - point.y)
      if (d <= distance) { nearest = point; distance = d }
    }
    inspect(nearest)
  }

  function zoom(factor) {
    const next = Math.max(0.5, Math.min(16, view.zoom * factor))
    setView({ x: view.x * next / view.zoom, y: view.y * next / view.zoom, zoom: next })
  }

  function keyboard(event) {
    const list = points.current
    if (event.key === '+' || event.key === '=') zoom(2)
    else if (event.key === '-') zoom(0.5)
    else if (event.key === 'Home') resetView()
    else if (event.key.startsWith('Arrow')) {
      const index = list.findIndex(p => p.event.arrival_us === focus)
      const next = ['ArrowRight', 'ArrowDown'].includes(event.key)
      inspect(list[index < 0 ? list.length - 1 : (index + (next ? 1 : -1) + list.length) % list.length])
    } else return
    event.preventDefault()
  }

  // Only to look at: nothing here takes the page's scrolling or the keyboard.
  if (simple) {
    return (
      <div className={styles.field}>
        <div className={styles.layers} data-simple role="img" aria-label={`Live view of ${radars.length === 1 ? 'radar' : 'radars'} ${radars.map(r => r.label).join(', ')}: beams turning, and aircraft lighting up as they reply`}>
          <canvas ref={plot} />
          <canvas ref={beams} />
        </div>
      </div>
    )
  }
  return (
    <div className={styles.field}>
      <div className={styles.layers}>
        <canvas ref={plot} tabIndex={0}
          aria-label="Reply field. Arrow keys inspect replies, plus and minus zoom, Home resets the view."
          onKeyDown={keyboard}
          onPointerDown={e => {
            e.currentTarget.setPointerCapture(e.pointerId)
            drag.current = { left: e.clientX, top: e.clientY, start: view }
          }}
          onPointerMove={pointer}
          onPointerUp={e => {
            const moved = drag.current?.moved
            drag.current = null
            if (!moved) pointer(e)
          }}
          onLostPointerCapture={() => { drag.current = null }}
        />
        <canvas aria-hidden="true" ref={beams} />
        <div className={styles.controls}>
          <button type="button" aria-label="Zoom out" disabled={view.zoom <= 0.5} onClick={() => zoom(0.5)}>−</button>
          <button type="button" aria-label="Zoom in" disabled={view.zoom >= 16} onClick={() => zoom(2)}>+</button>
          <button type="button" onClick={resetView}>Reset view</button>
        </div>
      </div>
      <div className={styles.legend}>
        {SCALES[mode]?.map(([colour, label]) => <span key={label}><b style={{ color: colour }}>■</b> {label}</span>)}
        <span><b style={{ color: '#58a6ff' }}>●</b> Receiver</span><span>○ Miss</span><span>＋ Ambiguous</span><span>■ Unassessed</span>
      </div>
      <div className={styles.legend}>Drag to pan · Hover, tap or use arrows to inspect · Hollow radar at edge lies beyond view</div>
    </div>
  )
}
