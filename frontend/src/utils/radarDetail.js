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

// The evidence for a radar's place, in a line: how many fits over how long, how tightly they
// agree, how far the fitted place is from the pin, and whether the newer fits moved away from the
// older ones. The two halves' medians are compared and their separation given, and said to be
// within or beyond the spread (the median distance of the fits from the fitted place) by that
// spread alone; with no spread there is no comparison. Under SHIFT_FLOOR_KM the separation is
// below what is worth reporting, and the line says so in those words.
export const SHIFT_MIN_FITS = 6
export const SHIFT_FLOOR_KM = 0.05

function compass(east, north) {
  return COMPASS[Math.round(((Math.atan2(east, north) * 180 / Math.PI + 360) % 360) / 45) % 8]
}

function spanText(seconds) {
  const hours = seconds / 3600
  if (hours < 1) return `${Math.max(1, Math.round(seconds / 60))} min`
  return hours < 48 ? `${Math.round(hours)} h` : `${Math.round(hours / 24)} days`
}

export function describeFitEvidence(detail) {
  const fits = [...detail.recent].sort((a, b) => a.ts - b.ts)
  if (fits.length === 0) return []
  const parts = [fits.length === 1 ? '1 recent fit' : `${fits.length} recent fits over ${spanText(fits[fits.length - 1].ts - fits[0].ts)}`]
  if (detail.spread_km != null && fits.length > 1) parts.push(`half within ${formatKmShort(detail.spread_km)} of the fitted place`)
  if (detail.pin) parts.push(`fitted place ${formatKmShort(detail.pin.distance_km)} from the pin`)
  const moved = halvesShift(fits)
  if (moved) {
    if (moved.km < SHIFT_FLOOR_KM) {
      parts.push(`the newer and older halves of the fits are less than ${formatKmShort(SHIFT_FLOOR_KM)} apart`)
    } else {
      const where = `the newer half of the fits sits ${formatKmShort(moved.km)} ${compass(moved.east, moved.north)} of the older half`
      const spread = detail.spread_km
      parts.push(spread == null ? where : `${where}, ${moved.km > spread ? 'beyond' : 'within'} their spread`)
    }
  }
  return parts
}

// How far the median of the newer half of the fits (oldest first) sits from that of the older
// half, in km and as east and north; null with fewer than SHIFT_MIN_FITS.
export function halvesShift(fits) {
  if (fits.length < SHIFT_MIN_FITS) return null
  const half = Math.floor(fits.length / 2)
  const centre = list => [median(list.map(fit => fit.east_km)), median(list.map(fit => fit.north_km))]
  const [oldEast, oldNorth] = centre(fits.slice(0, half))
  const [newEast, newNorth] = centre(fits.slice(fits.length - half))
  return { km: Math.hypot(newEast - oldEast, newNorth - oldNorth), east: newEast - oldEast, north: newNorth - oldNorth }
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

// A fit-history chart's value range: from the values (and 0 with zero), widened to at least
// minSpan so that a nearly flat series does not get ticks finer than its labels can show.
// flat says the values do not vary at all.
export function historyScale(values, { zero = false, minSpan }) {
  const least = Math.min(...values)
  const most = Math.max(...values)
  let low = zero ? Math.min(0, least) : least
  let high = zero ? Math.max(0, most) : most
  if (high - low < minSpan) {
    if (zero && low === 0) high = minSpan
    else if (zero && high === 0) low = -minSpan
    else {
      const middle = (low + high) / 2
      low = middle - minSpan / 2
      high = middle + minSpan / 2
    }
  }
  return { low, high, flat: most - least === 0 }
}

// Which points start a new stretch of a fit-history line: the first, and any after a gap of
// more than 3 times the usual spacing between fits, and at least minGapS. A line drawn across
// such a gap would suggest a measurement that was not made. With few gaps the long ones are
// themselves most of the median (two fits a day apart give a "usual" spacing of a day), so
// the spacing is only learnt from CADENCE_MIN_GAPS gaps or more; below that minGapS alone decides.
const CADENCE_MIN_GAPS = 5
export function historyBreaks(points, minGapS = 7200) {
  const gaps = points.slice(1).map((point, index) => point.ts - points[index].ts)
  const usual = gaps.length >= CADENCE_MIN_GAPS ? median(gaps) : 0
  const limit = Math.max(minGapS, 3 * usual)
  return points.map((point, index) => index === 0 || gaps[index - 1] > limit)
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

export const ELLIPSE_MIN_FITS = 10 // with fewer, the long axis is mostly noise (review 2026-12-13: 90th-percentile axis error 62 deg at 6 fits, 33 deg at 10)
const ELLIPSE_MIN_AXIS_KM = 0.01
const ELLIPSE_SHARE = 0.9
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

// The larger and smaller eigenvalues of a spread; the smaller as det / larger,
// which keeps its precision when the spread is long and thin.
function eigen(c) {
  const det = c.EE * c.NN - c.EN * c.EN
  const half = (c.EE + c.NN) / 2
  const major = half + Math.sqrt(Math.max(0, half * half - det))
  return { major, minor: major > 0 ? Math.max(0, det) / major : 0 }
}

// Why the recent fits give no ellipse, or null if they do. For the panel's message.
function noSpread(points, c) {
  if (points.length < ELLIPSE_MIN_FITS) return { reason: 'few', fits: points.length }
  const { major, minor } = eigen(c)
  if (!Number.isFinite(major) || !Number.isFinite(minor)) return { reason: 'invalid' }
  if (Math.sqrt(major) < ELLIPSE_MIN_AXIS_KM) return { reason: 'same_place' }
  if (Math.sqrt(minor) < ELLIPSE_MIN_AXIS_KM) return { reason: 'line', length_km: 2 * Math.sqrt(major) * 2 }
  return null
}

// Where about 9 in 10 of the recent fits land: {ellipse} or {reason}.
//
// Its shape and centre come from the fits' core, so one or two stray fits
// don't stretch it; its size is then set so 9 in 10 of these fits lie inside
// (the boundary is at distance 1). On the dev radars a left-out fit landed
// inside about 85 % of the time and the next fit about 81 %: the fits' tails
// are heavy and they drift. It is the spread of single fits, not how well
// their middle is known. The core is found from one start, so on rare knife
// edges a sub-metre change can swap a fit in or out of it; a multi-start core
// was tried and was no steadier (review 2026-12-13).
//
// reason is 'few' (with fits), 'same_place', 'line' (with length_km) or 'invalid'.
export function fitSpread(recent) {
  const points = (recent ?? []).map(fit => [fit.east_km, fit.north_km])
  const n = points.length
  if (n < ELLIPSE_MIN_FITS) return { reason: 'few', fits: n }
  const plain = spread(points)
  const before = noSpread(points, plain)
  if (before) return before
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
  if (!(coreScale > 0) || !Number.isFinite(coreScale)) return { reason: 'line', length_km: 4 * Math.sqrt(eigen(plain).major) }
  const kept = points.filter(p => distance2(c, ...p) / coreScale <= STRAY_D2)
  if (kept.length < 3) return { reason: 'invalid' }
  c = spread(kept)
  // Size: the boundary (distance 1) passes through the fit that puts 9 in 10 inside.
  const reach = points.map(p => distance2(c, ...p)).sort((a, b) => a - b)[Math.ceil(ELLIPSE_SHARE * n) - 1]
  if (!Number.isFinite(reach) || !(reach > 0)) return { reason: 'invalid' }
  c = { ...c, EE: c.EE * reach, EN: c.EN * reach, NN: c.NN * reach }
  const { major, minor } = eigen(c)
  const a = Math.sqrt(major)
  const b = Math.sqrt(minor)
  if (b < ELLIPSE_MIN_AXIS_KM) return { reason: 'line', length_km: 2 * a }
  const theta = 0.5 * Math.atan2(2 * c.EN, c.EE - c.NN) // long axis, radians anticlockwise from east
  const [ux, uy] = [Math.cos(theta), Math.sin(theta)]
  // Distance from the centre in units of the ellipse's own reach: 1 on its edge.
  const distance = (east, north) => Math.sqrt(distance2(c, east, north))
  const contains = (east, north) => distance2(c, east, north) <= 1 + 1e-9
  return {
    ellipse: {
      centre: { east_km: c.e, north_km: c.n },
      a_km: a,
      b_km: b,
      axisDeg: ((90 - theta * 180 / Math.PI) % 180 + 180) % 180,
      inside: points.filter(p => contains(...p)).length,
      total: n,
      contains,
      distance,
      // A point's offset from the centre along the long axis and across it, km (signed).
      along: (east, north) => ({
        major_km: (east - c.e) * ux + (north - c.n) * uy,
        minor_km: -(east - c.e) * uy + (north - c.n) * ux,
      }),
      points: (count = 72) => Array.from({ length: count + 1 }, (_, i) => {
        const t = 2 * Math.PI * i / count
        const x = a * Math.cos(t)
        const y = b * Math.sin(t)
        return { east_km: c.e + x * ux - y * uy, north_km: c.n + x * uy + y * ux }
      }),
    },
  }
}

// The ellipse alone, or null.
export function fitEllipse(recent) {
  return fitSpread(recent).ellipse ?? null
}

// What the panel says when there is no ellipse.
export function describeNoSpread(spreadResult) {
  switch (spreadResult.reason) {
    case 'few': return `${spreadResult.fits} recent fit${spreadResult.fits === 1 ? '' : 's'}; a spread ellipse needs ${ELLIPSE_MIN_FITS}`
    // A standard deviation, not a maximum: one fit can still lie further out.
    case 'same_place': return 'Too tight to draw: the recent fits vary by under 10 m (standard deviation) in every direction'
    case 'line': return `The recent fits lie along a line about ${formatSpreadKm(spreadResult.length_km)} long, with no measurable width`
    default: return 'The recent fits give no usable spread'
  }
}

const formatSpreadKm = value => (value < 1 ? `${Math.round(value * 1000)} m` : `${value.toFixed(1)} km`)

// The furthest east/west and north/south the ellipse reaches from the plot's centre.
function ellipseBox(ellipse) {
  const t = (90 - ellipse.axisDeg) * Math.PI / 180
  const halfE = Math.hypot(ellipse.a_km * Math.cos(t), ellipse.b_km * Math.sin(t))
  const halfN = Math.hypot(ellipse.a_km * Math.sin(t), ellipse.b_km * Math.cos(t))
  const { east_km: e, north_km: n } = ellipse.centre
  return [Math.abs(e) + halfE, Math.abs(n) + halfN]
}

// "18 of 20 fits within 2.4 × 0.6 km, long axis 35°–215°": full axis lengths.
export function describeEllipse(ellipse) {
  const axis = Math.round(ellipse.axisDeg) % 180
  return `${ellipse.inside} of ${ellipse.total} fits within ${formatSpreadKm(2 * ellipse.a_km)} × ${formatSpreadKm(2 * ellipse.b_km)}, long axis ${axis}°–${axis + 180}°`
}

// The pin against the ellipse: how far out, in the ellipse's own reach (1 on its
// edge), and its offset from the centre along the long axis and across it. Not a
// significance level: it compares the pin with where single fits land.
export function describePinAgainstEllipse(ellipse, pinEast, pinNorth) {
  const d = ellipse.distance(pinEast, pinNorth)
  const { major_km: along, minor_km: across } = ellipse.along(pinEast, pinNorth)
  const where = `${formatSpreadKm(Math.abs(along))} along the long axis, ${formatSpreadKm(Math.abs(across))} across`
  return {
    inside: d <= 1 + 1e-9,
    distance: d,
    text: d <= 1 + 1e-9 ? `pin inside (${d.toFixed(2)} of the way to the edge; ${where})` : `pin outside: ${d.toFixed(1)} × the ellipse's reach (${where})`,
  }
}
