import { median } from './radarDetail.js'

// One radar's own timing, as /api/radar/tracks/{id}/timing serves it (stage 4b-3 of retiring
// the code-level sync): its sync history, the misses of the bursts placed to it against its own
// beam, how they spread, and the aircraft they agree best on. Pure helpers for the radar page.

// Why a radar's sync is not usable, in plain words. The worker's reasons: iid.SyncUnusableReason
// and lanes.go laneUnusableReason.
const REASONS = {
  holdover: 'Holding on its last good timing',
  no_sync: 'No sync yet',
  residual_above_limit: 'Misses too large',
  strict_gate_failed: 'Failed the strict check',
  quality_below_threshold: 'Quality too low',
  rejects_most_frames: 'Rejecting most frames',
  period_disagrees_with_df: 'Period disagrees with the replies',
  previous_diagnostic: 'Not settled yet',
  // The disciplined model's (disciplined.go notUsable), when it gives the sync.
  model_waiting: 'Waiting for a sync or agreeing bursts',
  model_filling: 'Model still checking its fit',
  model_loose: 'Model fits its bursts loosely',
}

export function describeReason(reason) {
  if (typeof reason !== 'string' || !reason) return null
  return REASONS[reason] ?? reason.replaceAll('_', ' ').replace(/^./, c => c.toUpperCase())
}

// Whether a sync record's timing is the disciplined model's (RADAR_CORE_SYNC_MODE=disciplined). Then its
// phase, period, usability and residual (the model's fit) are the model's, and its jitter, frames, reference
// aircraft and bursts held are the lane sync's, which still runs beside the model.
export function fromModel(sync) {
  return sync?.sync_model === 'disciplined'
}

export function timingSource(sync) {
  return fromModel(sync) ? 'Disciplined model' : 'Lane sync'
}

// How the code's lanes took a burst: by its pulse pattern, as the code's only listed radar, by this
// radar's beam, or while it was starting (no usable radar claimed it).
export const ROUTES = [
  { key: 'sorted', label: 'Pulse pattern' },
  { key: 'sole', label: 'Only listed radar' },
  { key: 'gated', label: 'On its beam' },
  { key: 'seeded', label: 'While starting' },
]

export const GATE_DEG = 10 // the worker's lane gate: beyond it a burst is off the beam

// A radar's sync state, one word everywhere on the radar page. The lists, badges and charts all take
// it from here, so one radar cannot be called two things.
export const SYNC_STATES = {
  locked: { label: 'Locked', tone: 'good' },
  holding: { label: 'Holding', tone: 'warn' },
  acquiring: { label: 'Acquiring', tone: 'warn' },
  searching: { label: 'Searching', tone: 'none' },
  noData: { label: 'No data', tone: 'none' },
}

// sync: a radar's sync as reported, or one entry of its history. The reason is why it is not locked,
// when the worker gives one.
export function syncState(sync) {
  const key = !sync ? 'noData' : sync.usable ? 'locked' : sync.present === false ? 'searching'
    : sync.holdover || sync.not_usable === 'holdover' ? 'holding' : 'acquiring'
  const reason = sync && !sync.usable ? describeReason(sync.not_usable) : null
  return { key, ...SYNC_STATES[key], ...(reason && { reason }) }
}

// Older servers have no cursor epoch. In that case keep polling whole
// histories instead of guessing whether an unscoped sequence still belongs.
export function radarTimingQuery(radarId, held) {
  const cursor = held?.id === radarId ? held.cursor : null
  if (typeof cursor?.epoch !== 'string' || !cursor.epoch || !Number.isSafeInteger(cursor.seq) || cursor.seq <= 0) return 'since_seq=0'
  return new URLSearchParams({ since_seq: cursor.seq, cursor_epoch: cursor.epoch }).toString()
}

export function canMergeTimingDelta(previous, next) {
  return Boolean(previous && next && previous.id === next.id && next.cursor?.delta &&
    !next.cursor.reset && typeof previous.cursor?.epoch === 'string' && previous.cursor.epoch &&
    previous.cursor.epoch === next.cursor.epoch &&
    next.cursor.seq >= previous.cursor.seq)
}

// Replace fully on reset, a new history stream or an older server.
export function mergeTiming(previous, next) {
  if (!next) return previous
  if (!canMergeTimingDelta(previous, next)) return next
  const oldest = next.server_ts - next.window_s
  const bursts = previous.bursts.filter(b => b.ts >= oldest).concat(next.bursts)
  return { ...next, bursts }
}

// The sync history as runs of one state, for the status strip: each from its first entry to the
// next run's first (the last to now).
export function syncSegments(history, now) {
  const segments = []
  for (const entry of history ?? []) {
    const state = syncState(entry)
    const last = segments[segments.length - 1]
    if (last && last.key === state.key && last.reason === (state.reason ?? null)) continue
    if (last) last.to = entry.ts
    segments.push({ key: state.key, label: state.label, tone: state.tone, reason: state.reason ?? null, from: entry.ts, to: now })
  }
  return segments
}

const located = bursts => (bursts ?? []).filter(b => Number.isFinite(b.residual_deg))
const niceLimit = (value, steps) => steps.find(step => step >= value) ?? steps.at(-1)

// How far the error chart reaches either side of the beam: enough for 98 in 100 of the replies while
// locked (of all, if it never was), so that strays do not flatten the rest. Those beyond it are drawn
// at its edge.
export function errorLimit(bursts) {
  const rows = located(bursts)
  const locked = rows.filter(b => b.usable)
  const misses = (locked.length ? locked : rows).map(b => Math.abs(b.residual_deg)).sort((a, b) => a - b)
  return niceLimit(misses[Math.max(0, Math.ceil(0.98 * misses.length) - 1)] ?? 0, [3, 6, 12, 30])
}

// Bursts as chart points: minutes before now against the error, those beyond limitDeg held at
// the edge (and marked), at most maxPoints kept evenly through the window, the newest always.
export function burstPoints(bursts, now, { limitDeg = 30, maxPoints = 2000 } = {}) {
  const rows = located(bursts)
  const step = Math.max(1, Math.ceil(rows.length / maxPoints))
  const points = []
  for (let i = rows.length - 1; i >= 0; i -= step) {
    const b = rows[i]
    const clipped = Math.abs(b.residual_deg) > limitDeg
    points.push({
      minutes: (b.ts - now) / 60,
      miss: clipped ? Math.sign(b.residual_deg) * limitDeg : b.residual_deg,
      actual: b.residual_deg, clipped, usable: b.usable, icao: b.icao,
    })
  }
  return points.reverse()
}

// The median error of each minute while locked, null in one with fewer than three replies, so the line
// breaks. Before a lock the beam is a guess, and so are the errors from it.
export function errorTrend(bursts, now, minutes = 15) {
  const groups = Array.from({ length: minutes }, () => [])
  for (const b of located(bursts)) {
    if (!b.usable) continue
    const ago = Math.floor((now - b.ts) / 60)
    if (ago >= 0 && ago < minutes) groups[minutes - 1 - ago].push(b.residual_deg)
  }
  return groups.map((values, i) => ({ minutes: i + 0.5 - minutes, middle: values.length < 3 ? null : median(values) }))
}

// The errors in equal bins from +limitDeg down to -limitDeg, as they lie beside the chart, with
// those beyond in the end bins; split by whether the radar was locked.
export function errorBins(bursts, limitDeg, count = 24) {
  const width = 2 * limitDeg / count
  const bins = Array.from({ length: count }, (_, i) => ({ from: limitDeg - (i + 1) * width, to: limitDeg - i * width, locked: 0, other: 0 }))
  for (const b of located(bursts)) {
    const index = Math.min(count - 1, Math.max(0, Math.floor((limitDeg - b.residual_deg) / width)))
    bins[index][b.usable ? 'locked' : 'other'] += 1
  }
  return bins
}

// How close the replies came to the beam while the radar was locked, and how many of them missed it.
export function errorFigures(bursts) {
  const misses = located(bursts).filter(b => b.usable).map(b => Math.abs(b.residual_deg)).sort((a, b) => a - b)
  return {
    replies: misses.length,
    median: median(misses),
    p90: misses[Math.max(0, Math.ceil(0.9 * misses.length) - 1)] ?? null,
    off: misses.filter(miss => miss > GATE_DEG).length,
  }
}

// The rotation while locked, in ms from its median, and how far its chart reaches. Entries
// without a lock have none, so the line breaks there.
export function rotationDrift(history, now) {
  const middle = median((history ?? []).filter(h => h.usable && Number.isFinite(h.period_s)).map(h => h.period_s))
  const rows = (history ?? []).map(h => ({
    minutes: (h.ts - now) / 60, ms: h.usable && Number.isFinite(h.period_s) ? (h.period_s - middle) * 1000 : null,
  }))
  const most = Math.max(0, ...rows.map(row => Math.abs(row.ms ?? 0)))
  return { rows, limit: niceLimit(most, [0.5, 1, 2, 5, 10, 20, 50, 100]), known: rows.filter(row => row.ms != null).length }
}

// The radar the workspace shows for a code: the one asked for if it is on the code, else the
// first usable, else the first.
export function chooseRadar(radars, wantedId) {
  if (!radars?.length) return null
  return radars.find(r => r.id === wantedId)?.id
    ?? radars.find(r => r.beam?.usable)?.id
    ?? radars[0].id
}

export function formatDeg(value, digits = 1) {
  return Number.isFinite(value) ? `${value.toFixed(digits)}°` : '—'
}
