import { share } from './receiverQuality.js'
import { fmtDateTime } from './format.js'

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

/** Positions received differed by up to this many percentage points between ordinary days, at the same traffic. */
export const CLEAR_POINTS = 5

/** What a comparison of two periods says, in one line. */
export function changeSentence({ before, after }, [first, second] = ['before', 'after'], when = 'after the change') {
  const [was, is] = [before, after].map(Math.round)  // so that the words fit the figures shown
  return Math.abs(is - was) < CLEAR_POINTS ? `No clear difference in positions received: ${was}% ${first}, ${is}% ${second}, at the same traffic.`
    : `${is > was ? 'More' : 'Fewer'} positions received ${when}: ${is}% against ${was}%, at the same traffic.`
}

/** Why there is no answer about positions, with or without other figures to show. */
export function noPositions({ timed, positions_since: since, before, after }, others) {
  const only = others ? ' The other figures can.' : ''
  if (!timed) return 'Positions received can’t be compared: this needs positions from your receiver’s Beast output. Here they come from readsb.' + only
  // Waiting does not help a period that ended before the first record.
  const late = [before, after].some(side => !side.minutes && since && side.end <= since)
  if (late) return `Positions received can’t be compared: this dashboard has recorded them since ${fmtDateTime(since)}.` + only
  return `Not enough ${others ? 'positions ' : ''}recorded at the same traffic yet. Both sides need an hour or more with a similar number of aircraft.`
}

/** Both periods at one distance by number of aircraft. A step that only one of them has is kept empty. */
export function comparisonPoints({ step, points }, band) {
  const both = points.map(p => ({ aircraft: p.aircraft, before: p.before[band], after: p.after[band] }))
    .filter(p => p.before != null && p.after != null)
  if (!both.length) return []
  const known = new Map(both.map(p => [p.aircraft, p]))
  const first = both[0].aircraft
  return Array.from({ length: (both.at(-1).aircraft - first) / step + 1 }, (_, i) => {
    const aircraft = first + i * step
    return { aircraft, middle: aircraft + step / 2, ...known.get(aircraft) }
  })
}

const MARGIN_S = 600  // left out around a change

/** A period as kept in the address, "start-end" in seconds. No start: from the oldest record; no end: until now. */
export function periodRange(text) {
  const [, start, end] = /^(\d{0,10})-(\d{0,10})$/.exec(text ?? '') ?? []
  return start == null || (!start && !end) ? null : { start: Number(start), end: Number(end) }
}

/** The times between changes, newest first: in each the receiver stayed as it was. Notes made together are one change. */
export function stretches(notes) {
  const changes = []
  for (const { ts, label } of [...notes].sort((a, b) => a.ts - b.ts)) {
    const last = changes.at(-1)
    if (last && ts - last.end <= 2 * MARGIN_S) Object.assign(last, { end: ts, label: last.label + ', ' + label })
    else changes.push({ start: ts, end: ts, label })
  }
  if (!changes.length) return []
  return [{ value: '-' + (changes[0].start - MARGIN_S), label: `Before “${changes[0].label}”` },
    ...changes.map((c, i) => ({ value: c.end + MARGIN_S + '-' + (changes[i + 1] ? changes[i + 1].start - MARGIN_S : ''),
      label: `“${c.label}”` + (changes[i + 1] ? '' : ', until now') }))].reverse()
}

/** Why two periods cannot be compared, or null. */
export function periodsProblem(first, second, now, oldest) {
  const [a, b] = [first, second].map(p => ({ start: p.start, end: p.end || now }))
  if (a.end <= a.start || b.end <= b.start) return 'A period must end after it starts.'
  if (a.end <= oldest || b.end <= oldest) return 'Choose periods in the last 30 days.'
  if (a.start < b.end && b.start < a.end) return 'The periods overlap. Choose two that do not.'
  return null
}
