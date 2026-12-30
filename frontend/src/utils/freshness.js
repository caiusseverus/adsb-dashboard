import { share } from './receiverQuality.js'

// Counts are of aircraft seen every 10 s. With fewer than this a share says little.
export const MIN_SAMPLES = 20
const sum = list => list.reduce((a, b) => a + b, 0)

/** "0–50 nm" and so on. The last group of the counts, without a known distance, has no label. */
export const bandLabels = edges => [...edges.map((to, i) => (edges[i - 1] ?? 0) + '–' + to), edges.at(-1) + '+'].map(b => b + ' nm')

const cell = (fresh, n) => ({ share: share(fresh, n), n, few: n < MIN_SAMPLES })

/** The table of one group: for each value its share up to date by distance and overall, and its typical age. */
export function freshnessTable(group, bands) {
  const total = sum(group.n)
  const row = counts => ({ bands: Array.from({ length: bands }, (_, i) => cell(counts[i], group.n[i])), all: cell(sum(counts), total) })
  return {
    total, unplaced: share(group.n.at(-1), total), complete: row(group.complete),
    values: Object.entries(group.values).map(([name, v]) => ({ name, age: v.age_s, ...row(v.fresh) })),
  }
}

export const completeShare = recent => recent ? share(sum(recent.adsb.complete), sum(recent.adsb.n)) : null

/** Round steps up to 100 %, from below the lowest of the values. */
export function percentTicks(values) {
  const low = Math.min(100, ...values.filter(Number.isFinite))
  const step = low >= 50 ? 10 : 20
  const from = Math.min(100 - step, Math.floor(low / step) * step)
  return Array.from({ length: (100 - from) / step + 1 }, (_, i) => from + i * step)
}

/** One point of the history: the share complete, overall and by distance. */
export function freshnessPoint(p) {
  if (!p.n) return p
  const point = { ts: p.ts, minutes: p.minutes, events: p.events, complete: share(sum(p.complete), sum(p.n)) }
  p.n.slice(0, -1).forEach((n, i) => { point['band' + i] = n < MIN_SAMPLES ? null : share(p.complete[i], n) })
  p.received?.forEach((v, i) => { point['received' + i] = v })
  return point
}

/** Positions received by number of aircraft. A step without a recording is kept empty, so that no line is drawn across it. */
export function trafficPoints(data) {
  const { step, points = [] } = data ?? {}
  if (!points.length) return []
  const known = new Map(points.map(p => [p.aircraft, p]))
  const first = points[0].aircraft
  return Array.from({ length: (points.at(-1).aircraft - first) / step + 1 }, (_, i) => {
    const aircraft = first + i * step
    const p = known.get(aircraft)
    return { ...p, aircraft, middle: aircraft + step / 2, ...Object.fromEntries((p?.received ?? []).map((v, k) => ['received' + k, v])) }
  })
}
