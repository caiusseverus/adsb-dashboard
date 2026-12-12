import { bearingDeg, destinationPoint, haversineNm } from './geo.js'
import { spacingMatch } from './timingBursts.js'

const retentionUs = 6 * 3600e6
const sampleLimit = 120_000

// One compact record per completed DF11 burst. Keep measurements independent
// of the site fit and fingerprint, which can both improve during a session.
export function createBeamStore() {
  return { samples: new Map(), epoch: null, lastPrune: 0, lastEnd: new Map() }
}

export function recordBeamBursts(store, history) {
  const { iid, epoch, nowUs, bursts } = history
  if (epoch !== store.epoch) {
    Object.assign(store, createBeamStore(), { epoch })
  }
  const last = store.lastEnd.get(iid) ?? -Infinity
  for (const burst of bursts) {
    if (burst.end < last) break
    if (!burst.gaps.length || store.samples.has(burst.id)) continue
    const replies = burst.replies.filter(event => event.df === 11)
    const fix = replies.find(event => Number.isFinite(event.range_nm) && event.range_nm >= 0 && Number.isFinite(event.bearing_deg))
    store.samples.set(burst.id, {
      iid, end: burst.end, count: replies.length,
      duration: burst.end - replies[0].arrival_us,
      gaps: burst.gaps.slice(0, 8),
      range: fix?.range_nm, bearing: fix?.bearing_deg,
    })
  }
  if (bursts.length) store.lastEnd.set(iid, Math.max(last, bursts[0].end))
  if (nowUs - store.lastPrune > 60e6 || store.samples.size > sampleLimit) {
    for (const [key, sample] of store.samples) {
      if (sample.end <= nowUs - retentionUs) store.samples.delete(key)
    }
    if (store.samples.size > sampleLimit) {
      const oldest = [...store.samples].sort((a, b) => a[1].end - b[1].end)
      for (const [key] of oldest.slice(0, Math.max(5000, oldest.length - sampleLimit))) store.samples.delete(key)
    }
    store.lastPrune = nowUs
  }
}

export function radarGeometry(sample, receiver, site) {
  if (!receiver || !site || ![...receiver, sample.bearing, sample.range, site.lat, site.lon].every(Number.isFinite)) return null
  const { lat, lon } = destinationPoint(...receiver, sample.bearing, sample.range)
  return {
    range: haversineNm(site.lat, site.lon, lat, lon),
    azimuth: bearingDeg(site.lat, site.lon, lat, lon),
  }
}

export function percentile(sorted, fraction) {
  return sorted.length ? sorted[Math.ceil(sorted.length * fraction) - 1] : null
}

export function buildBeamProfile(samples, { iid, period, track, tracks, receiver, nowUs, minutes, minimum, matched, view, band }) {
  const points = []
  const site = track?.pin ?? track
  const cutoff = nowUs - minutes * 60e6
  let missing = 0
  let oldest = nowUs
  if (period > 0) {
    for (const sample of samples) {
      if (sample.iid !== iid || sample.end <= cutoff || sample.end > nowUs || sample.count < minimum) continue
      if (matched && spacingMatch(sample.gaps, tracks) !== String(track?.id)) continue
      const position = radarGeometry(sample, receiver, site)
      if (!position && (view !== 'distribution' || band !== 'all')) {
        missing++
        continue
      }
      if (band !== 'all' && Math.min(3, Math.floor(position.range / 50)) !== Number(band)) continue
      const span = sample.duration * 360 / (period * 1e6)
      points.push({ span, x: position?.[view], age: (nowUs - sample.end) / (minutes * 60e6) })
      oldest = Math.min(oldest, sample.end)
    }
  }
  const sorted = points.map(p => p.span).sort((a, b) => a - b)
  return {
    points, missing, oldest, median: percentile(sorted, 0.5),
    p90: percentile(sorted, 0.9), p95: percentile(sorted, 0.95),
    limit: Math.max(2, Math.ceil((percentile(sorted, 0.99) ?? 4) * 1.1)),
  }
}
