import { radarLabel } from './radarList.js'

// The codes table: what each code hears, which radars it has, and the state of its timing.
// A code has no place of its own; its radars have.

export const TIMING = {
  synced: { label: 'Synced', tone: 'good', title: "The code's own timing agrees with recent replies" },
  holdover: { label: 'Holdover', tone: 'warn', title: 'Timing is coasting on the last good fit' },
  not_synced: { label: 'Not synced', tone: 'bad', title: 'There is a timing model but it is not usable now' },
  none: { label: 'None', tone: 'none', title: 'No timing model for this code' },
}

export function formatRate(perMin) {
  if (perMin == null) return '—'
  return perMin >= 100 ? `${Math.round(perMin)}` : perMin.toFixed(1)
}

export function describeRadars(code) {
  if (code.radars === 0 && code.tentative === 0) return 'None found'
  const found = `${code.radars} found`
  return code.tentative > 0 ? `${found} · ${code.tentative} tentative` : found
}

// Pins are checked against the fits: a pin within 5 km of its radar's fitted place agrees.
export function describePins(code) {
  if (code.radars === 0) return { text: '—', tone: 'none' }
  if (code.pinned === 0) return { text: 'No pins', tone: 'none' }
  const off = code.pinned - code.pin_checked
  const text = `${code.pin_checked} of ${code.radars} agree${off > 0 ? ` · ${off} off` : ''}`
  return { text, tone: off > 0 ? 'warn' : code.pin_checked === code.radars ? 'good' : 'none' }
}

const RADAR_SYNC_TITLES = {
  synced: 'its own timing agrees with recent replies',
  holdover: 'coasting on its last good timing',
  not_synced: 'it has a timing model but it is not usable now',
  none: 'no timing model yet',
}

// A pin note cut to a name for a badge: up to the first comma, semicolon or bracket, at most 16
// characters, cut after a whole word where one fits.
const NAME_MAX = 16

export function shortName(note) {
  const name = (note ?? '').split(/[,;(]/)[0].trim()
  if (name.length <= NAME_MAX) return name
  let kept = ''
  for (const word of name.split(/\s+/)) {
    const next = kept ? `${kept} ${word}` : word
    if (next.length > NAME_MAX - 1) break
    kept = next
  }
  return `${kept || name.slice(0, NAME_MAX - 1)}…`
}

// For the radar chosen to time the code's replies: whether the worker reports its sync in use.
function chosenNote(sync) {
  if (sync.main && sync.state === 'synced') return 'Its sync is the one used'
  if (sync.main) return 'Its sync is the one chosen, but not locked now'
  return 'Its sync is the one chosen, but the worker has not reported it as the one used lately'
}

// The sync of each found radar on the code, as badges: every radar has its own.
// A code with no found radar shows the code's own timing state instead. radars (the radar list,
// optional) gives each badge its pin's name and the evidence behind its state.
export function describeRadarSyncs(code, radars = []) {
  const syncs = code.radar_syncs || []
  if (syncs.length === 0) {
    return [{ key: 'code', ...(TIMING[code.timing] ?? TIMING.none) }]
  }
  const follows = code.timing_follows?.id
  const byId = new Map(radars.map(radar => [radar.id, radar]))
  return syncs.map(sync => {
    const state = TIMING[sync.state] ?? TIMING.none
    const name = radarLabel({ iid: code.iid, number: sync.number })
    const radar = byId.get(sync.id)
    const pinName = shortName(radar?.pin?.note)
    // The counts come with the state, from the same report.
    const evidence = sync.sync_frames != null && sync.rejected_frames != null
      ? `. ${sync.sync_frames} of ${sync.sync_frames + sync.rejected_frames} frames agreed${sync.bursts != null ? `, ${sync.bursts} bursts held` : ''}`
      : ''
    return {
      key: sync.id,
      tone: state.tone,
      label: syncs.length > 1 ? `${sync.number ?? '?'}${pinName ? ` ${pinName}` : ''} · ${state.label}` : state.label,
      title: `Radar ${name}${radar?.pin?.note ? ` (${radar.pin.note})` : ''}: ${RADAR_SYNC_TITLES[sync.state] ?? RADAR_SYNC_TITLES.none}`
        + evidence + (sync.id === follows ? `. ${chosenNote(sync)}` : ''),
    }
  })
}

// The table shows codes with a radar, found or tentative. A code with none is folded away unless
// it is selected, marked unresolvable, or its search is at work on it (queued, searching or fitting).
const BUSY = new Set(['due', 'searching', 'fitting'])

export function splitCodes(codes, selectedIid) {
  const shown = []
  const folded = []
  for (const code of codes ?? []) {
    const keep = code.radars > 0 || code.tentative > 0 || code.iid === selectedIid
      || code.unresolvable_reason || BUSY.has(code.search?.state)
    ;(keep ? shown : folded).push(code)
  }
  return { shown, folded }
}

export function timingFollows(code) {
  const radar = code.timing_follows
  if (!radar) return null
  return radarLabel({ iid: code.iid, number: radar.number })
}

// Each found radar's pulse spacing: radars on one code differ here.
export function describeSpacings(code) {
  const spacings = code.spacings || []
  if (spacings.length === 0) return '—'
  return spacings.map(s => `${s.number == null ? '' : `${s.number}: `}${s.spacing_ms.toFixed(2)}`).join(' · ') + ' ms'
}

function duration(seconds) {
  const s = Math.max(0, Math.round(seconds))
  if (s < 60) return `${s} s`
  const m = Math.round(s / 60)
  if (m < 60) return `${m} min`
  const h = Math.floor(m / 60)
  return m % 60 ? `${h} h ${m % 60} min` : `${h} h`
}

// Where the radar search stands on a code: gathering bursts, queued, searching,
// fitting, or waiting for its next search. The title has the detail. overall
// is the search as a whole: the bursts, and how far back, a code needs.
export function describeSearch(code, overall, now) {
  const minBursts = overall?.min_bursts
  const minSpan = overall?.min_span_s
  const search = code.search
  if (!search) return { text: '—', tone: 'none', title: 'The radar search has not reported this code' }
  const lines = [`${search.bursts} bursts held, over the last ${duration(search.span_s)}`]
  if (search.last) {
    const found = search.last.found.length === 0 ? 'no periods' : search.last.found
      .map(f => `${f.period_s.toFixed(3)} s (${f.outcome})`).join(', ')
    lines.push(`Last search ${duration(now - search.last.ts)} ago on ${search.last.bursts} bursts: ${found}`)
  } else {
    lines.push('Not searched yet')
  }
  if (search.settled) lines.push('Settled: the last search found only confirmed radars, so it is searched every 3 h')
  if (search.state === 'gathering' && minBursts && minSpan) {
    // A search needs both enough bursts and enough time; say which is still short.
    const short = [
      search.bursts < minBursts && `${minBursts - search.bursts} more bursts`,
      search.span_s < minSpan && `${Math.ceil((minSpan - search.span_s) / 60)} more min of them`,
    ].filter(Boolean)
    lines.push(`The next search needs ${minBursts} bursts spread over ${Math.round(minSpan / 60)} min: ${short.length ? `still ${short.join(' and ')}` : 'both met'}. Bursts come from aircraft replying to this code, so a quiet code fills slowly`)
  }
  const title = lines.join('\n')
  switch (search.state) {
    case 'gathering':
      // Enough bursts, but not yet over enough time to fit.
      if (minBursts && minSpan && search.bursts >= minBursts) {
        return { text: `Gathering · ${Math.floor(search.span_s / 60)} of ${Math.round(minSpan / 60)} min`, tone: 'none', title }
      }
      return { text: `Gathering ${search.bursts}${minBursts ? ` / ${minBursts}` : ''}`, tone: 'none', title }
    case 'due':
      return { text: search.place ? `Queued #${search.place}` : 'Queued', tone: 'warn', title }
    case 'searching':
      return { text: 'Searching', tone: 'good', title }
    case 'fitting':
      return { text: search.pending_fits > 1 ? `Fitting · ${search.pending_fits} left` : 'Fitting', tone: 'good', title }
    default: {
      const next = `next in ${duration(search.due_in_s)}`
      return search.settled
        ? { text: `Settled · ${next}`, tone: 'none', title }
        : { text: `Waiting · ${next}`, tone: 'none', title }
    }
  }
}

// The search as a whole: how much of the machine is free and how hard it works.
export function describePace(search) {
  if (!search) return null
  const share = 1 / (1 + search.idle_factor)
  const free = search.free_cpu == null ? 'free CPU unknown' : `${Math.round(search.free_cpu * 100)} % CPU free`
  return `Search: ${free}, working ${Math.round(share * 100)} % of the time`
}
