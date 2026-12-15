export const BURST_GAP_US = 200_000
const NEAR_US = 10_000
const nearbyFormats = new Set([4, 5, 20, 21])

// A visual comparison with the published spacing, not radar-core's classifier.
// Require two supporting gaps and a majority of all observed DF11 gaps.
export function spacingMatch(gapsMs, tracks) {
  const matches = tracks.filter(track => {
    const spacing = track.fingerprint?.spacing_ms
    if (!(spacing > 0)) return false
    let hits = 0
    for (const gap of gapsMs) {
      const multiple = Math.round(gap / spacing)
      if (multiple >= 1 && multiple <= 6 && Math.abs(gap - multiple * spacing) <= 0.25) hits++
    }
    return hits >= 2 && hits * 2 > gapsMs.length
  })
  if (!matches.length) return 'unknown'
  return matches.length > 1 ? 'ambiguous' : String(matches[0].id)
}

// Work from the unfiltered timing feed. An inferred DF4/5 IID can be 30 s
// old, so associate by immediate same-aircraft proximity instead.
export function buildBursts(events, iid, nowUs, windowUs, mixed, tracks, startUs = events[0]?.arrival_us) {
  const cutoff = nowUs - windowUs
  const byAircraft = new Map()
  for (const event of events) {
    if (!event.icao || event.arrival_us > nowUs) continue
    if (event.df !== 11 || event.iid !== iid) continue
    let aircraft = byAircraft.get(event.icao)
    if (!aircraft) {
      aircraft = { groups: [], nearby: [], rivals: [] }
      byAircraft.set(event.icao, aircraft)
    }
    let group = aircraft.groups.at(-1)
    if (!group || event.arrival_us - group.at(-1).arrival_us > BURST_GAP_US) {
      group = []
      aircraft.groups.push(group)
    }
    group.push(event)
  }

  if (mixed) {
    for (const event of events) {
      const aircraft = byAircraft.get(event.icao)
      if (!aircraft || event.arrival_us > nowUs) continue
      if (event.df === 11 && event.iid && event.iid !== iid) aircraft.rivals.push(event.arrival_us)
      if (nearbyFormats.has(event.df)) aircraft.nearby.push(event)
    }
  }

  const bursts = []
  for (const { groups, nearby, rivals } of byAircraft.values()) {
    for (const direct of groups) {
      const first = direct[0]
      const end = direct.at(-1).arrival_us
      // A closed burst has a stable start, count and sequence. Skip the
      // truncated left edge of a newly connected stream.
      if (first.arrival_us - startUs <= BURST_GAP_US) continue
      if (end <= cutoff || nowUs - end <= BURST_GAP_US) continue
      const replies = [...direct]
      for (const candidate of nearby) {
        const time = candidate.arrival_us
        if (time < first.arrival_us - NEAR_US || time > end + NEAR_US) continue
        if (!direct.some(event => Math.abs(event.arrival_us - time) <= NEAR_US)) continue
        if (rivals.some(other => Math.abs(other - time) <= NEAR_US)) continue
        replies.push(candidate)
      }
      if (replies.length < 2) continue
      replies.sort((a, b) => a.arrival_us - b.arrival_us)
      const gaps = direct.slice(1).map((event, i) => (event.arrival_us - direct[i].arrival_us) / 1000)
      const start = replies[0].arrival_us
      bursts.push({
        icao: first.icao, start, end, replies, gaps,
        span: (replies.at(-1).arrival_us - start) / 1000,
        match: spacingMatch(gaps, tracks),
      })
    }
  }
  return bursts.sort((a, b) => b.end - a.end)
}

function median(values) {
  if (!values.length) return null
  values.sort((a, b) => a - b)
  const mid = Math.floor(values.length / 2)
  return values.length % 2 ? values[mid] : (values[mid - 1] + values[mid]) / 2
}

export function burstSummary(bursts) {
  const gaps = bursts.flatMap(burst => burst.gaps)
  const gap = median(gaps)
  const sequences = new Map()
  let messages = 0
  for (const burst of bursts) {
    const sequence = burst.replies.map(event => event.df).join(' → ')
    sequences.set(sequence, (sequences.get(sequence) ?? 0) + 1)
    messages += burst.replies.length
  }
  return {
    gap,
    deviation: median(gaps.map(value => Math.abs(value - gap))),
    span: median(bursts.map(burst => burst.span)),
    messages,
    sequences: [...sequences].sort((a, b) => b[1] - a[1]).slice(0, 3),
  }
}

export const persistenceOptions = [5, 10, 30, 60, 120, 300]
const historyUs = persistenceOptions.at(-1) * 1e6
const replyLimit = 60_000

// Seed a newly selected code from all recent replies, even after the
// shorter message timeline rolls over. Preserve the stream's left edge
// so the first complete burst isn't mistaken for a truncated one.
export function retainReplies(previous, incoming, nowUs) {
  const cutoff = nowUs - historyUs - BURST_GAP_US
  const replies = incoming.filter(e => e.df === 11 || nearbyFormats.has(e.df))
  let events = (previous?.events ?? []).concat(replies)
  if (previous?.events.length && replies.length && replies[0].seq <= previous.events.at(-1).seq) {
    events = [...new Map(events.map(e => [e.seq, e])).values()].sort((a, b) => a.seq - b.seq)
  }
  events = events.filter(e => e.arrival_us >= cutoff).slice(-replyLimit)
  const startUs = Math.max(cutoff, previous?.startUs ?? incoming[0]?.arrival_us ?? nowUs,
    events.length === replyLimit ? events[0].arrival_us : -Infinity)
  return { events, startUs }
}

// Keep only closed bursts for the selected code. The stream replays overlapping
// windows, so use the first direct reply's sequence as the identity.
export function extendBurstHistory(previous, timing, iid) {
  const { epoch, nowUs } = timing
  const prior = previous?.epoch === epoch && previous?.iid === iid && previous.nowUs <= nowUs
    ? previous : null
  const seed = prior ? null : timing.replies
  const events = seed?.events ?? timing.events
  const streamStart = seed?.startUs ?? events[0]?.arrival_us ?? nowUs
  const cutoff = nowUs - historyUs
  let startUs = Math.max(cutoff, Math.min(prior?.startUs ?? nowUs, streamStart))
  const fresh = buildBursts(events, iid, nowUs, historyUs, true, [], streamStart)
  const combined = new Map()
  for (const burst of prior?.bursts ?? []) {
    if (burst.end > cutoff) combined.set(burst.id, burst)
  }
  for (const burst of fresh) {
    const id = burst.replies.find(event => event.df === 11).seq
    combined.set(id, { ...burst, id })
  }
  const bursts = [...combined.values()].sort((a, b) => b.end - a.end)
  let replies = 0
  for (let i = 0; i < bursts.length; i++) {
    replies += bursts[i].replies.length
    if (replies > replyLimit) {
      startUs = bursts[i].end
      bursts.length = i
      break
    }
  }
  return { epoch, iid, nowUs, startUs, bursts }
}

export function visibleBursts(history, windowUs, mixed, tracks) {
  const visible = []
  for (const burst of history.bursts) {
    if (burst.end <= history.nowUs - windowUs) break
    if (!mixed && !burst.gaps.length) continue
    const replies = mixed ? burst.replies : burst.replies.filter(event => event.df === 11)
    const start = replies[0].arrival_us
    visible.push({
      ...burst, replies, start, span: (replies.at(-1).arrival_us - start) / 1000,
      match: spacingMatch(burst.gaps, tracks),
    })
  }
  return visible
}

export function overlayStyle(seconds) {
  const density = Math.max(0, Math.min(1, Math.log(seconds / 10) / Math.log(30)))
  return { radius: 2 - 1.25 * density, opacity: 1 - 0.55 * density }
}
