// One radar's detail: where its fits fall around its pin, and how they changed over time.

const COMPASS = ['N', 'NE', 'E', 'SE', 'S', 'SW', 'W', 'NW']

export function median(values) {
  if (values.length === 0) return null
  const sorted = [...values].sort((a, b) => a - b)
  const middle = Math.floor(sorted.length / 2)
  return sorted.length % 2 ? sorted[middle] : (sorted[middle - 1] + sorted[middle]) / 2
}

// "1.2 km NE of the pin", from an offset in km east and north.
export function describeOffset({ east_km: east, north_km: north }, relativeTo) {
  const km = Math.hypot(east, north)
  const what = relativeTo === 'pin' ? 'the pin' : 'the fitted place'
  if (km < 0.05) return `on ${what}`
  const bearing = (Math.atan2(east, north) * 180 / Math.PI + 360) % 360
  const distance = km < 1 ? `${Math.round(km * 1000)} m` : `${km.toFixed(1)} km`
  return `${distance} ${COMPASS[Math.round(bearing / 45) % 8]} of ${what}`
}

// Half-width of a square plot that holds every fit, the place and (if there is one) the pin's 5 km circle.
// With an ellipse (from fitEllipse) the plot holds that too.
export function scatterExtentKm(detail, agreeKm = 5, ellipse = null) {
  const reach = [
    ...detail.recent.flatMap(fit => [Math.abs(fit.east_km), Math.abs(fit.north_km)]),
    Math.abs(detail.place_offset.east_km), Math.abs(detail.place_offset.north_km),
    ...(ellipse ? ellipseBox(ellipse) : []),
  ]
  const needed = Math.max(0.5, ...reach) * 1.15
  return detail.pin && needed > agreeKm * 0.6 ? Math.max(needed, agreeKm * 1.1) : needed
}

// Each fit's period as parts per million from the median of the recent fits: how steady the rotation is.
export function periodPpm(recent) {
  const middle = median(recent.map(fit => fit.period_s))
  return recent.map(fit => ({ ts: fit.ts, value: (fit.period_s / middle - 1) * 1e6 }))
}

// Round axis ticks from 0 (or a negative minimum) to at least max.
export function niceTicks(min, max, count = 4) {
  const span = Math.max(max - min, 1e-9)
  const raw = span / count
  const power = 10 ** Math.floor(Math.log10(raw))
  const step = [1, 2, 5, 10].map(m => m * power).find(s => s >= raw)
  const first = Math.floor(min / step) * step
  const ticks = []
  for (let value = first; value < max + step * 0.999; value += step) ticks.push(Number(value.toPrecision(12)))
  return ticks
}

// --- Fingerprint: what a radar's replies look like, from the worker's latest period search.

const MULTIPLE_TOLERANCE = 0.02 // a gap within 2 % of a whole number of spacings is a missed reply, not a stagger
const STAGGER_MIN_SHARE = 0.05

export function describeSpacing(fp) {
  if (!fp) return null
  return `${fp.spacing_ms.toFixed(2)} ms between interrogations, about ${Math.round(1000 / fp.spacing_ms)} a second`
}

// Peaks that are not whole multiples of the spacing mean the radar staggers its pulses.
export function staggerPeaks(fp) {
  if (!fp) return []
  return fp.peaks.filter(peak => {
    const ratio = peak.ms / fp.spacing_ms
    return peak.share >= STAGGER_MIN_SHARE && Math.abs(ratio - Math.round(ratio)) > MULTIPLE_TOLERANCE * Math.max(1, Math.round(ratio))
  })
}

export function describePeaks(fp) {
  if (!fp || fp.peaks.length === 0) return null
  return fp.peaks.map(peak => `${peak.ms.toFixed(2)} ms ${Math.round(peak.share * 100)} %`).join(' · ')
}

// The span over which aircraft answer, not the antenna's half-power width: replies
// from outside that width widen it, missed first or last replies narrow it.
export const FEW_LONG_BURSTS = 30

export function describeBeam(fp) {
  if (!fp || fp.beam_deg == null) return null
  const count = fp.long_bursts == null ? '' : ` from ${fp.long_bursts} bursts`
  return `observed beam span ${fp.beam_deg.toFixed(1)}° (p90 burst ${fp.burst_ms.toFixed(1)} ms${count})`
}

export function beamIsUncertain(fp) {
  return fp?.long_bursts != null && fp.long_bursts < FEW_LONG_BURSTS
}

// How the fitted place compares with the operator's pin, which is ground truth.
export function describePinCheck(pin) {
  if (pin.fits_elsewhere) {
    return {
      text: ', but good fits agree with each other away from it: the pin may be on a neighbouring head, or this may be another radar',
      tone: 'warn',
    }
  }
  return pin.agrees ? { text: ', agrees', tone: 'good' } : { text: ', more than 5 km off', tone: 'warn' }
}

// One fit's evidence, for its tooltip; older fits have none.
export function describeEvidence(fit) {
  const parts = []
  if (fit.loss_s != null) parts.push(`residual ${(fit.loss_s * 1000).toFixed(1)} ms`)
  if (fit.halves_km != null) parts.push(`halves ${formatKmShort(fit.halves_km)} apart`)
  return parts.join(' · ')
}

function formatKmShort(km) {
  return km < 1 ? `${Math.round(km * 1000)} m` : `${km.toFixed(1)} km`
}

// Chi-square, two degrees of freedom: the boundary of the drawn ellipse is
// scaled to this, so a_km and b_km are its semi-axes.
export const ELLIPSE_LEVEL = 4.605
const ELLIPSE_MIN_FITS = 6
const ELLIPSE_MIN_AXIS_KM = 0.01
const CORE_SHARE = 0.75 // the shape comes from the tightest three quarters of the fits...
const STRAY_D2 = 9.21   // ...plus any others within the 99 % chi-square distance of that core

// Mean and covariance (n - 1) of points [east, north].
function spread(points) {
  const n = points.length
  const e = points.reduce((sum, p) => sum + p[0], 0) / n
  const nn = points.reduce((sum, p) => sum + p[1], 0) / n
  let EE = 0
  let EN = 0
  let NN = 0
  for (const [pe, pn] of points) {
    EE += (pe - e) ** 2
    EN += (pe - e) * (pn - nn)
    NN += (pn - nn) ** 2
  }
  return { e, n: nn, EE: EE / (n - 1), EN: EN / (n - 1), NN: NN / (n - 1) }
}

// Squared Mahalanobis distance of a point from a spread; Infinity if it has no width.
function distance2(c, east, north) {
  const det = c.EE * c.NN - c.EN * c.EN
  if (!(det > 0)) return Infinity
  const de = east - c.e
  const dn = north - c.n
  return (c.NN * de * de - 2 * c.EN * de * dn + c.EE * dn * dn) / det
}

// Where 9 in 10 of the recent fits land. Its shape and centre come from the
// fits' core, so one or two stray fits don't stretch it; its size is then set
// so 9 in 10 of these fits lie inside. On the dev radars a left-out fit landed
// inside about 85 % of the time, so the fits' tails are heavy. It is the
// spread of single fits, not how well their middle is known. Null with too few
// fits or a spread with no width.
export function fitEllipse(recent, level = ELLIPSE_LEVEL) {
  if (!recent || recent.length < ELLIPSE_MIN_FITS) return null
  const points = recent.map(fit => [fit.east_km, fit.north_km])
  const n = points.length
  const h = Math.ceil(CORE_SHARE * n)
  // The core: start from the fits nearest the coordinate median, then keep the
  // h fits nearest the core's own spread until that set stops changing.
  const middle = [0, 1].map(k => median(points.map(p => p[k])))
  const nearest = order => order.slice(0, h).map(([, i]) => i).sort((a, b) => a - b)
  let core = nearest(points.map((p, i) => [Math.hypot(p[0] - middle[0], p[1] - middle[1]), i]).sort((a, b) => a[0] - b[0]))
  let c = spread(core.map(i => points[i]))
  for (let step = 0; step < 20; step++) {
    const next = nearest(points.map((p, i) => [distance2(c, ...p), i]).sort((a, b) => a[0] - b[0]))
    if (next.join() === core.join()) break
    core = next
    c = spread(core.map(i => points[i]))
  }
  // Rescale the core so its median distance is a normal spread's, take back the
  // fits within reach of it, and take the shape and centre from those.
  const coreScale = median(points.map(p => distance2(c, ...p))) / (2 * Math.LN2)
  if (!(coreScale > 0) || !Number.isFinite(coreScale)) return null
  const kept = points.filter(p => distance2(c, ...p) / coreScale <= STRAY_D2)
  if (kept.length < 3) return null
  c = spread(kept)
  // Size: the boundary passes through the fit that puts 9 in 10 inside.
  const reach = points.map(p => distance2(c, ...p)).sort((a, b) => a - b)[Math.ceil(0.9 * n) - 1]
  if (!Number.isFinite(reach) || !(reach > 0)) return null
  const f = reach / level
  c = { ...c, EE: c.EE * f, EN: c.EN * f, NN: c.NN * f }
  const det = c.EE * c.NN - c.EN * c.EN
  const half = (c.EE + c.NN) / 2
  const root = Math.sqrt(Math.max(0, half * half - det))
  const a = Math.sqrt((half + root) * level)
  const b = Math.sqrt(Math.max(0, half - root) * level)
  if (b < ELLIPSE_MIN_AXIS_KM) return null
  const theta = 0.5 * Math.atan2(2 * c.EN, c.EE - c.NN) // long axis, radians anticlockwise from east
  const contains = (east, north) => distance2(c, east, north) <= level * (1 + 1e-9)
  return {
    centre: { east_km: c.e, north_km: c.n },
    a_km: a,
    b_km: b,
    axisDeg: ((90 - theta * 180 / Math.PI) % 180 + 180) % 180,
    inside: points.filter(p => contains(...p)).length,
    total: n,
    contains,
    points: (count = 72) => Array.from({ length: count + 1 }, (_, i) => {
      const t = 2 * Math.PI * i / count
      const x = a * Math.cos(t)
      const y = b * Math.sin(t)
      return {
        east_km: c.e + x * Math.cos(theta) - y * Math.sin(theta),
        north_km: c.n + x * Math.sin(theta) + y * Math.cos(theta),
      }
    }),
  }
}

// The furthest east/west and north/south the ellipse reaches from the plot's centre.
function ellipseBox(ellipse) {
  const t = (90 - ellipse.axisDeg) * Math.PI / 180
  const halfE = Math.hypot(ellipse.a_km * Math.cos(t), ellipse.b_km * Math.sin(t))
  const halfN = Math.hypot(ellipse.a_km * Math.sin(t), ellipse.b_km * Math.cos(t))
  const { east_km: e, north_km: n } = ellipse.centre
  return [Math.abs(e) + halfE, Math.abs(n) + halfN]
}

// "9 in 10 within 1.2 × 0.4 km, long axis 35°–215°"
export function describeEllipse(ellipse) {
  const km = value => (value < 1 ? `${Math.round(value * 1000)} m` : `${value.toFixed(1)} km`)
  const axis = Math.round(ellipse.axisDeg) % 180
  return `9 in 10 within ${km(2 * ellipse.a_km)} × ${km(2 * ellipse.b_km)}, long axis ${axis}°–${axis + 180}°`
}
