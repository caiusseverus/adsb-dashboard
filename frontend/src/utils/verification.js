import { bearingDeg, destinationPoint } from './geo.js'
import { beamBearingDeg, signedBearingResidual } from './radarList.js'

function located(site) {
  return Number.isFinite(site?.lat) && Math.abs(site.lat) <= 90
    && Number.isFinite(site.lon) && Math.abs(site.lon) <= 180
}

// The receiver provides the aircraft coordinates. Each beam is assessed from
// its own site, at the reply's timestamp, even when it misses the tolerance.
export function assessReply(event, radars, receiver, tolerance = 6) {
  const aircraft = located(receiver) && Number.isFinite(event.bearing_deg)
    && Number.isFinite(event.range_nm) && event.range_nm >= 0
    ? destinationPoint(receiver.lat, receiver.lon, event.bearing_deg, event.range_nm)
    : null
  const comparisons = []
  if (aircraft) {
    for (const radar of radars ?? []) {
      if (!located(radar) || !radar.beam?.usable || !(radar.beam.periodUs > 0)) continue
      const predicted = beamBearingDeg(radar.beam, event.arrival_us)
      if (!Number.isFinite(predicted)) continue
      const observed = bearingDeg(radar.lat, radar.lon, aircraft.lat, aircraft.lon)
      const error = signedBearingResidual(observed, predicted)
      comparisons.push({ radar, predicted, observed, error })
    }
  }
  comparisons.sort((a, b) => Math.abs(a.error) - Math.abs(b.error))
  // Allow for round-off when converting a bearing to a position and back.
  const candidates = comparisons.filter(item => Math.abs(item.error) <= tolerance + 1e-9)
  const status = !comparisons.length ? 'unassessed'
    : !candidates.length ? 'miss' : candidates.length === 1 ? 'unique' : 'ambiguous'
  return {
    ...event,
    latitude: aircraft?.lat ?? null,
    longitude: aircraft?.lon ?? null,
    status,
    comparisons,
    candidates,
    match: comparisons[0] ?? null,
  }
}

// Angle-sign interpretation is for a clockwise beam. Half a turn has no
// unambiguous early/late ordering.
export function residualTiming(error) {
  if (Math.abs(error) === 180) return 'opposite'
  return error < 0 ? 'late' : error > 0 ? 'early' : 'aligned'
}

// Describes agreement with a listed beam, including misses. The current
// position-verification stream has no independent radar identity labels.
export function verificationStats(events) {
  const absolute = []
  let sine = 0
  let cosine = 0
  for (const event of events) {
    const error = event.match?.error
    if (!Number.isFinite(error)) continue
    absolute.push(Math.abs(error))
    sine += Math.sin(error * Math.PI / 180)
    cosine += Math.cos(error * Math.PI / 180)
  }
  const n = absolute.length
  if (!n) return null
  absolute.sort((a, b) => a - b)
  return {
    bias: Math.hypot(sine, cosine) < n * 1e-9 ? null : signedBearingResidual(Math.atan2(sine, cosine) * 180 / Math.PI, 0),
    medianAbs: (absolute[Math.floor((n - 1) / 2)] + absolute[Math.floor(n / 2)]) / 2,
    p95: absolute[Math.ceil(n * 0.95) - 1],
    shares: [1, 3, 6].map(limit => absolute.filter(value => value <= limit + 1e-9).length / n),
  }
}

// Fold the raw ring into a trail and a fixed 60-second evidence window.
// Choose a model by arrival time, since a delayed reply can cross a revision.
export function verificationWindow({ rows, revisions, start, nowUs, trailUs, focus, isolate, assess }) {
  const events = []
  const summary = []
  let singleListed = !!focus
  let index = 0
  for (const row of rows) {
    if (row.arrival_us < start || row.arrival_us > nowUs) continue
    while (index + 1 < revisions.length && revisions[index + 1].start <= row.arrival_us) index++
    while (index > 0 && revisions[index].start > row.arrival_us) index--
    const revision = revisions[index]
    const reply = assess(row, revision)
    if (nowUs - row.arrival_us <= 60_000_000) {
      if (revision?.confirmedCount !== 1 || revision.radars[0]?.id !== focus?.id) singleListed = false
      summary.push(reply)
    }
    if (nowUs - row.arrival_us > trailUs) continue
    if (isolate && !reply.candidates.some(c => c.radar.id === focus.id)) continue
    events.push(reply)
  }
  return { events, summary, singleListed: singleListed && summary.length > 0 }
}
