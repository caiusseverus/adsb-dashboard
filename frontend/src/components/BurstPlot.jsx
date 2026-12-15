import { codeName } from '../utils/codeName'
import { radarLabel } from '../utils/radarList'
import { recordBeamBursts } from '../utils/beamProfile'
import { useEffect, useMemo, useRef, useState } from 'react'
import { burstSummary, extendBurstHistory, overlayStyle, persistenceOptions, visibleBursts } from '../utils/timingBursts'
import styles from '../pages/ReceiverPage.module.css'
import local from './BurstPlot.module.css'

const colours = { 11: '#58a6ff', 4: '#56d990', 5: '#ffda66', 20: '#c397ff', 21: '#ff955e' }
const ms = value => value == null ? '—' : `${value.toFixed(2)} ms`
const rowLimit = 12

// Small soft-edged stamps make repeated hits brighter without blurring the
// time axis. Build each colour once, outside the animation loop.
const stamps = new Map()
function pointStamp(df) {
  if (!stamps.has(df)) {
    const tile = document.createElement('canvas')
    tile.width = tile.height = 24
    const ctx = tile.getContext('2d')
    const gradient = ctx.createRadialGradient(12, 12, 0, 12, 12, 12)
    gradient.addColorStop(0, colours[df])
    gradient.addColorStop(0.35, colours[df] + 'cc')
    gradient.addColorStop(1, colours[df] + '00')
    ctx.fillStyle = gradient
    ctx.fillRect(0, 0, 24, 24)
    stamps.set(df, tile)
  }
  return stamps.get(df)
}

function drawBursts(canvas, bursts, raster, span, spacing, nowUs, windowUs) {
  const w = canvas.clientWidth
  const h = canvas.clientHeight
  const scale = window.devicePixelRatio || 1
  if (canvas.width !== Math.round(w * scale) || canvas.height !== Math.round(h * scale)) {
    canvas.width = Math.round(w * scale)
    canvas.height = Math.round(h * scale)
  }
  const ctx = canvas.getContext('2d')
  ctx.setTransform(scale, 0, 0, scale, 0, 0)
  ctx.fillStyle = '#090e14'
  ctx.fillRect(0, 0, w, h)
  const left = raster ? 64 : 16
  const width = w - left - 24
  const bottom = h - 24
  const laneH = (bottom - 6) / rowLimit
  ctx.font = '11px monospace'
  if (raster) {
    for (let i = 0; i < rowLimit; i += 2) {
      ctx.fillStyle = '#101923'
      ctx.fillRect(0, 6 + i * laneH, w, laneH)
    }
  }
  ctx.textAlign = 'center'
  for (let i = 0; i <= 5; i++) {
    const x = left + width * i / 5
    ctx.fillStyle = '#263444'
    ctx.fillRect(x, 6, 1, bottom - 6)
    ctx.fillStyle = '#a7b6c7'
    ctx.fillText(`${span * i / 5}${i === 5 ? ' ms' : ''}`, x, h - 7)
  }
  if (spacing >= 0.5) {
    ctx.fillStyle = '#e4b45666'
    for (let t = spacing; t <= span; t += spacing) {
      ctx.fillRect(left + width * t / span, 6, 1, bottom - 6)
    }
  }
  ctx.textAlign = 'right'
  const smoke = !raster && windowUs > 10e6
  const { radius, opacity } = overlayStyle(windowUs / 1e6)
  if (smoke) ctx.globalCompositeOperation = 'lighter'
  const count = raster ? Math.min(bursts.length, rowLimit) : bursts.length
  for (let i = count - 1; i >= 0; i--) {
    const burst = bursts[i]
    const age = nowUs - burst.end
    if (age >= windowUs) continue
    const mid = 6 + laneH * (i + 0.5)
    if (raster) {
      ctx.fillStyle = '#afc3d9'
      ctx.fillText(burst.icao, left - 10, mid + 4)
    }
    ctx.globalAlpha = raster ? 1 : opacity * Math.min(1, (1 - age / windowUs) * 1.2)
    for (const event of burst.replies) {
      const offset = (event.arrival_us - burst.start) / 1000
      if (offset > span) break
      const spread = (Math.imul(event.seq, 0x9e3779b1) >>> 0) / 4294967296
      const y = raster ? mid : 10 + spread * (bottom - 14)
      const x = left + width * offset / span
      if (smoke) {
        const size = radius * 4
        ctx.drawImage(pointStamp(event.df), x - size / 2, y - size / 2, size, size)
        continue
      }
      ctx.fillStyle = colours[event.df]
      ctx.beginPath()
      ctx.arc(x, y, raster ? 3 : radius, 0, Math.PI * 2)
      ctx.fill()
    }
    ctx.globalAlpha = 1
  }
  ctx.globalCompositeOperation = 'source-over'
}

function GapHistogram({ bursts }) {
  const bins = new Uint32Array(200)
  for (const { gaps } of bursts) {
    for (const gap of gaps) if (gap >= 0 && gap < 50) bins[Math.floor(gap * 4)]++
  }
  const peak = Math.max(...bins)
  if (!peak) return null
  return (
    <div className={local.histogram}>
      <span>DF11 gaps · 0–50 ms · 0.25 ms bins</span>
      <svg viewBox="0 0 200 32" preserveAspectRatio="none" role="img" aria-label="DF11 gap histogram">
        {Array.from(bins, (n, i) => n > 0 && (
          <rect key={i} x={i} width="0.9" height={32 * n / peak} y={32 - 32 * n / peak} fill="#58a6ff">
            <title>{`${i / 4}–${(i + 1) / 4} ms · ${n} gaps`}</title>
          </rect>
        ))}
      </svg>
      <div className={local.axis}>{[0, 10, 20, 30, 40, 50].map(t => <span key={t}>{t}</span>)}</div>
    </div>
  )
}

export default function BurstPlot({ iid, timing, beamStore, liveTiming, persistence, onPersistence, tracks, selected, paused }) {
  const windowUs = persistence * 1e6
  const [history, setHistory] = useState(() => extendBurstHistory(null, timing, iid))
  const liveHistory = useRef(history)
  useEffect(() => {
    // Continue collecting during pause without mutating the frozen display.
    if (liveTiming.epoch !== timing.epoch) return
    if (liveHistory.current.nowUs !== liveTiming.nowUs) {
      liveHistory.current = extendBurstHistory(liveHistory.current, liveTiming, iid)
    }
    recordBeamBursts(beamStore, liveHistory.current)
    if (!paused) setHistory(liveHistory.current)
  }, [liveTiming, timing.epoch, iid, paused, beamStore])
  const coveredS = Math.min(persistence, (history.nowUs - history.startUs) / 1e6)
  const [mode, setMode] = useState('overlay')
  const [span, setSpan] = useState(50)
  const [mixed, setMixed] = useState(false)
  const [filter, setFilter] = useState('')
  const canvasRef = useRef(null)
  const raster = mode === 'raster'
  const candidates = useMemo(() => tracks.filter(t => t.fingerprint?.spacing_ms > 0), [tracks])
  const all = useMemo(() => visibleBursts(history, windowUs, mixed, candidates),
    [history, windowUs, mixed, candidates])
  const track = candidates.find(t => String(t.id) === filter)
  const active = track || filter === 'unknown' || filter === 'ambiguous' ? filter : ''
  const bursts = useMemo(() => active ? all.filter(b => b.match === active) : all, [all, active])
  const summary = useMemo(() => burstSummary(bursts), [bursts])
  const spacing = (track ?? (active ? null : selected))?.fingerprint?.spacing_ms
  const clipped = bursts.filter(burst => burst.span > span).length
  const matched = all.filter(burst => burst.match !== 'unknown' && burst.match !== 'ambiguous').length

  useEffect(() => {
    const canvas = canvasRef.current
    const start = performance.now()
    const draw = () => {
      const now = history.nowUs + (paused ? 0 : (performance.now() - start) * 1000)
      drawBursts(canvas, bursts, raster, span, spacing, now, windowUs)
    }
    draw()
    const resize = new ResizeObserver(draw)
    resize.observe(canvas)
    const timer = paused ? null : setInterval(draw, 80)
    return () => {
      clearInterval(timer)
      resize.disconnect()
    }
  }, [history, bursts, raster, span, spacing, paused, windowUs])

  return (
    <section className={styles.card}>
      <div className={local.controls}>
        <strong>{codeName(iid)} · Reply bursts</strong>
        <select className={styles.select} aria-label="Burst view" value={mode} onChange={e => setMode(e.target.value)}>
          <option value="overlay">Overlay</option>
          <option value="raster">Raster</option>
        </select>
        <select className={styles.select} aria-label="Burst span" value={span} onChange={e => setSpan(Number(e.target.value))}>
          {[20, 50, 100, 200].map(n => <option key={n} value={n}>{n} ms</option>)}
        </select>
        <label>Persistence{' '}
          <select className={styles.select} value={persistence} onChange={e => onPersistence(Number(e.target.value))}>
            {persistenceOptions.map(seconds => <option key={seconds} value={seconds}>
              {seconds < 60 ? `${seconds} s` : `${seconds / 60} min`}
            </option>)}
          </select>
        </label>
        <select className={styles.select} aria-label="Burst spacing match" value={active} onChange={e => setFilter(e.target.value)}>
          <option value="">All spacings</option>
          {candidates.map(t => <option key={t.id} value={t.id}>Radar {radarLabel({ iid, number: t.number })} · {ms(t.fingerprint.spacing_ms)}</option>)}
          <option value="unknown">Unclassified</option>
          <option value="ambiguous">Ambiguous</option>
        </select>
        <label><input type="checkbox" checked={mixed} onChange={e => setMixed(e.target.checked)} /> Include nearby replies</label>
      </div>
      <p className={styles.iidNote}>
        Zero is the first displayed reply from each aircraft. {raster ? 'Newest bursts first, up to 12 rows.' : persistence > 10 ? 'Repeated arrivals build bright bands. Wider bands show more variation in reply timing.' : 'Older dots fade out.'}
        {' '}Burst boundaries use a 200 ms gap between DF11 replies. {spacing > 0 && `Gold guides every ${ms(spacing)}.`}
      </p>
      {mixed && <p className={styles.iidNote}>Other formats are possible matches within 10 ms of DF11 from the same aircraft. Reply order alone cannot establish the interrogation sequence.</p>}
      <div className={styles.sourceKey}>
        {[11, 4, 5, 20, 21].filter(df => mixed || df === 11).map(df =>
          <span key={df} style={{ color: colours[df] }}>● DF{df}{df !== 11 && ' inferred'}</span>)}
        <span>{clipped ? `${clipped} bursts extend beyond the axis` : ''}</span>
      </div>
      <canvas ref={canvasRef} aria-label="Replies aligned by burst start" className={local.plot} />
      <div className={local.stats}>
        <span>{bursts.length} bursts in {Math.floor(coveredS)} s{coveredS < persistence && ` of ${persistence} s`} · {coveredS > 0 ? (bursts.length / coveredS).toFixed(1) : '—'}/s</span>
        <span>{bursts.length ? (summary.messages / bursts.length).toFixed(1) : '—'} replies/burst</span>
        <span>Median span {ms(summary.span)}</span>
        <span>Median DF11 gap {ms(summary.gap)}</span>
        <span title="Median absolute deviation of DF11 gaps">Gap MAD {ms(summary.deviation)}</span>
      </div>
      <div className={local.details}>
        <div>
          <p className={styles.iidNote}>{bursts.length ? 'Most frequent reply sequences' : 'Waiting for two replies from the same aircraft within 200 ms…'}</p>
          {summary.sequences.map(([sequence, count]) => <div className={local.sequence} key={sequence} title={sequence}>{count} × DF {sequence}</div>)}
        </div>
        <GapHistogram bursts={bursts} />
      </div>
      {candidates.length > 0 && <p className={styles.iidNote}>
        {matched} of {all.length} bursts match one spacing estimate. At least two DF11 gaps and a majority must fall within 0.25 ms of a multiple (1–6×). Shared matches are ambiguous.
      </p>}
    </section>
  )
}
