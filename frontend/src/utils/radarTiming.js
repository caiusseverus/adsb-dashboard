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
  { key: 'sorted', label: 'Pulse pattern', colour: '#bc8cff' },
  { key: 'sole', label: 'Only listed radar', colour: '#388bfd' },
  { key: 'gated', label: 'On its beam', colour: '#3fb950' },
  { key: 'seeded', label: 'While starting', colour: '#8b949e' },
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

// Bursts as chart points: minutes before now against the miss, misses beyond limitDeg pinned at
// the edge (and marked), at most maxPoints kept evenly through the window, the newest always.
export function burstPoints(bursts, now, { limitDeg = 30, maxPoints = 2000 } = {}) {
  const located = (bursts ?? []).filter(b => Number.isFinite(b.residual_deg))
  const step = Math.max(1, Math.ceil(located.length / maxPoints))
  const points = []
  for (let i = located.length - 1; i >= 0; i -= step) {
    const b = located[i]
    const clipped = Math.abs(b.residual_deg) > limitDeg
    points.push({
      minutes: (b.ts - now) / 60,
      miss: clipped ? Math.sign(b.residual_deg) * limitDeg : b.residual_deg,
      actual: b.residual_deg, clipped, route: b.route, usable: b.usable, icao: b.icao,
    })
  }
  return points.reverse()
}

// Misses while usable as a histogram of binDeg bins from -limitDeg to +limitDeg; misses beyond
// fall in the end bins.
export function missHistogram(bursts, { binDeg = 1, limitDeg = 20, usableOnly = true } = {}) {
  const n = Math.round(2 * limitDeg / binDeg)
  const bins = Array.from({ length: n }, (_, i) => ({ from: -limitDeg + i * binDeg, count: 0 }))
  for (const b of bursts ?? []) {
    if (!Number.isFinite(b.residual_deg) || (usableOnly && !b.usable)) continue
    const index = Math.min(n - 1, Math.max(0, Math.floor((b.residual_deg + limitDeg) / binDeg)))
    bins[index].count += 1
  }
  return bins.map(bin => ({ ...bin, centre: bin.from + binDeg / 2 }))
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
