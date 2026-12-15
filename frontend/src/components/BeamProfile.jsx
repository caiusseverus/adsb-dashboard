import { codeName } from '../utils/codeName'
import { radarLabel } from '../utils/radarList'
import { useEffect, useRef, useState } from 'react'
import { buildBeamProfile, percentile } from '../utils/beamProfile'
import styles from '../pages/ReceiverPage.module.css'
import local from './BurstPlot.module.css'

const degrees = n => n == null ? '—' : `${n.toFixed(2)}°`

function drawProfile(canvas, profile, view) {
  const { points, limit } = profile
  const w = canvas.clientWidth
  const h = canvas.clientHeight
  const scale = window.devicePixelRatio || 1
  canvas.width = Math.round(w * scale)
  canvas.height = Math.round(h * scale)
  const ctx = canvas.getContext('2d')
  ctx.scale(scale, scale)
  ctx.fillStyle = '#090e14'
  ctx.fillRect(0, 0, w, h)
  const left = 48
  const width = w - left - 28
  const height = h - 48
  const bottom = height + 14
  const histogram = view === 'distribution'
  const azimuth = view === 'azimuth'
  const extent = histogram ? limit : azimuth ? 360 : Math.max(50, Math.ceil(points.reduce((max, p) => Math.max(max, p.x), 0) / 50) * 50)
  const bins = Array.from({ length: histogram ? 60 : 24 }, () => [])
  for (const point of points) {
    const x = histogram ? point.span : point.x
    if (x <= extent) bins[Math.min(bins.length - 1, Math.floor(x / extent * bins.length))].push(point.span)
  }
  const ymax = histogram ? Math.max(4, Math.ceil(Math.max(...bins.map(bin => bin.length)) / 4) * 4) : limit
  ctx.font = '11px monospace'
  ctx.textAlign = 'right'
  for (let i = 0; i <= 4; i++) {
    const y = bottom - height * i / 4
    ctx.fillStyle = '#263444'
    ctx.fillRect(left, y, width, 1)
    ctx.fillStyle = '#afc3d9'
    ctx.fillText((i * ymax / 4) + (histogram ? '' : '°'), left - 6, y + 4)
  }
  ctx.textAlign = 'center'
  const ticks = azimuth && w > 550 ? 8 : 4
  for (let i = 0; i <= ticks; i++) {
    const x = left + width * i / ticks
    ctx.fillStyle = '#22303b'
    ctx.fillRect(x, 14, 1, height)
    ctx.fillStyle = '#afc3d9'
    ctx.fillText(`${extent * i / ticks}${histogram || azimuth ? '°' : ' NM'}`, x, bottom + 19)
  }
  if (!histogram) {
    ctx.fillStyle = '#58baff'
    const size = points.length > 2000 ? 1.6 : 3
    for (const p of points) {
      if (p.span > limit) continue
      ctx.globalAlpha = (points.length > 5000 ? 0.35 : 0.85) * (1 - 0.8 * p.age)
      ctx.fillRect(left + width * p.x / extent - size / 2, bottom - height * p.span / limit - size / 2, size, size)
    }
    ctx.globalAlpha = 1
  }
  const step = width / bins.length
  bins.forEach((bin, i) => {
    if (histogram) {
      ctx.fillStyle = '#58a6ff'
      const bar = height * bin.length / ymax
      ctx.fillRect(left + step * i, bottom - bar, Math.max(1, step - 1), bar)
    } else if (bin.length >= 10) {
      const p90 = percentile(bin.sort((a, b) => a - b), 0.9)
      if (p90 > limit) return
      ctx.fillStyle = '#f2b84b'
      ctx.fillRect(left + step * i + 1, bottom - height * p90 / limit - 1, step - 2, 3)
    }
  })
}

function ProfileChart({ profile, view }) {
  const ref = useRef(null)
  useEffect(() => {
    const canvas = ref.current
    const observer = new ResizeObserver(() => drawProfile(canvas, profile, view))
    observer.observe(canvas)
    return () => observer.disconnect()
  }, [profile, view])
  return <canvas className={local.plot} ref={ref} aria-label={`Observed beam span by ${view}`} />
}

export default function BeamProfile({ store, iid, timing, receiver, tracks, selected, codePeriod, paused }) {
  const [choice, setChoice] = useState('')
  const [minutes, setMinutes] = useState(360)
  const [minimum, setMinimum] = useState(3)
  const [mode, setMode] = useState('range')
  const [band, setBand] = useState('all')
  const [strict, setStrict] = useState(true)
  const [profile, setProfile] = useState(null)
  const automatic = selected ?? tracks[0] // the radar the fold follows, else the code's first
  const chosen = tracks.find(t => String(t.id) === choice)
  const track = chosen ?? automatic
  const period = track?.period_s ?? codePeriod
  const site = track?.pin ?? track
  const spatial = receiver && Number.isFinite(site?.lat) && Number.isFinite(site?.lon)
  const view = spatial ? mode : 'distribution'
  const matched = strict && !!track?.fingerprint?.spacing_ms
  const clock = useRef(timing.nowUs)
  clock.current = timing.nowUs
  // Sample the long history on a slower cadence than the live reply plot.
  useEffect(() => {
    const refresh = () => {
      const nowUs = clock.current
      const result = buildBeamProfile(store.samples.values(), {
        iid, period, track, tracks, receiver, nowUs, minutes, minimum, matched, view,
        band: spatial ? band : 'all',
      })
      setProfile({ ...result, clipped: result.points.filter(p => p.span > result.limit).length, ageS: Math.floor((nowUs - result.oldest) / 1e6) })
    }
    refresh()
    if (paused) return
    const timer = setInterval(refresh, 5000)
    return () => clearInterval(timer)
  }, [store, iid, period, track, tracks, receiver, minutes, minimum, matched, view, band, spatial, paused])

  const clipped = profile?.clipped ?? 0
  return (
    <section className={styles.card}>
      <div className={local.controls}>
        <strong>{codeName(iid)} · Beam profile</strong>
        {tracks.length > 0 && <label>Radar{' '}
          <select aria-label="Beam profile radar" className={styles.select} value={chosen ? choice : ''} onChange={e => setChoice(e.target.value)}>
            <option value="">Auto ({radarLabel({ iid, number: automatic?.number })})</option>
            {tracks.map(t => <option key={t.id} value={t.id}>{radarLabel({ iid, number: t.number })} · {t.period_s.toFixed(4)} s</option>)}
          </select>
        </label>}
        <select className={styles.select} aria-label="Beam profile view" value={view} onChange={e => setMode(e.target.value)}>
          <option disabled={!spatial} value="range">Span vs range</option>
          <option disabled={!spatial} value="azimuth">Span vs azimuth</option>
          <option value="distribution">Span distribution</option>
        </select>
        <label>History{' '}
          <select className={styles.select} value={minutes} onChange={e => setMinutes(Number(e.target.value))}>
            {[5, 15, 30, 60, 120, 360].map(n => <option key={n} value={n}>{n < 60 ? `${n} min` : `${n / 60} h`}</option>)}
          </select>
        </label>
        <label>Min replies{' '}
          <select className={styles.select} value={minimum} onChange={e => setMinimum(Number(e.target.value))}>
            {[2, 3, 4, 5, 6, 8, 10].map(n => <option key={n}>{n}</option>)}
          </select>
        </label>
        {spatial && <select aria-label="Radar range band" className={styles.select} value={band} onChange={e => setBand(e.target.value)}>
          <option value="all">All ranges</option>
          {['0–50 NM', '50–100 NM', '100–150 NM', '150+ NM'].map((label, i) => <option key={label} value={i}>{label}</option>)}
        </select>}
        {track?.fingerprint?.spacing_ms > 0 && <label><input type="checkbox" checked={strict} onChange={e => setStrict(e.target.checked)} /> Unique spacing matches only</label>}
      </div>
      {!period ? <p className={styles.iidNote}>Waiting for a rotation period.</p> : profile && <>
        <p className={styles.iidNote}>
          Observed DF11 reply span at {period.toFixed(4)} s per turn. {matched ? 'Radar attribution is estimated from reply gaps.' : 'All bursts on this code are included and may mix radars.'}
          {' '}{spatial ? `Distances and bearings use the ${track.pin ? 'pinned' : 'fitted'} site.` : 'Range and azimuth require a receiver position and radar site.'}
        </p>
        <p className={styles.iidNote}>
          {view === 'distribution' ? 'Burst count by angular span.' : `Span in degrees vs ${view === 'range' ? 'ground range' : 'true azimuth clockwise from north'}. Gold marks the 90th percentile in bins with at least 10 bursts.`}
        </p>
        <ProfileChart profile={profile} view={view} />
        <div className={local.stats}>
          <span>{profile.points.length.toLocaleString()} bursts</span>
          {profile.points.length > 0 && <span>Oldest {profile.ageS < 60 ? `${profile.ageS} s` : `${Math.floor(profile.ageS / 60)} min`}</span>}
          <span>Median {degrees(profile.median)}</span>
          <span>P90 {degrees(profile.p90)}</span>
          <span>P95 {degrees(profile.p95)}</span>
          {profile.missing > 0 && <span>{profile.missing} missing positions</span>}
          {clipped > 0 && <span>{clipped} above axis, included in statistics</span>}
        </div>
        {!profile.points.length && <p className={styles.iidNote}>No matching bursts yet. Try fewer minimum replies or a wider selection.</p>}
        <p className={styles.iidNote}>Collects while this code is selected. Updates every 5 s. Keeps up to 6 hours or 120,000 bursts across codes until you leave Timing or the stream resets.</p>
      </>}
    </section>
  )
}
