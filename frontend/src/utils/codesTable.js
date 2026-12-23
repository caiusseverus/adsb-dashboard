import { describeSync, radarLabel } from './radarList.js'

// The codes table: what each code hears, which radars it has, and each radar's own sync.
// A code has no place or sync of its own; its radars have.

export function formatRate(perMin) {
  if (perMin == null) return '—'
  return perMin >= 100 ? `${Math.round(perMin)}` : perMin.toFixed(1)
}

export function describeRadars(code) {
  if (code.tentative > 0) return `${code.radars} · ${code.tentative} possible`
  return code.radars > 0 ? String(code.radars) : 'None'
}

// Pins are checked against the fits: a pin within 5 km of its radar's fitted place agrees.
export function describePins(code) {
  if (code.radars === 0) return { text: '—', tone: 'none' }
  if (code.pinned === 0) return { text: 'No pins', tone: 'none' }
  const off = code.pinned - code.pin_checked
  const text = `${code.pin_checked} of ${code.radars} agree${off > 0 ? ` · ${off} off` : ''}`
  return { text, tone: off > 0 ? 'warn' : code.pin_checked === code.radars ? 'good' : 'none' }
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

// The sync of each found radar on the code, as badges, from the radar list like everywhere else on
// the page. A code has no sync of its own. radars is null until the list has been read.
export function describeRadarSyncs(code, radars) {
  if (!radars) return [{ key: 'none', label: '—', tone: 'none', title: 'The list of radars has not been read yet' }]
  const mine = radars
    .filter(radar => radar.iid === code.iid && radar.confirmed && !radar.ghost_of)
    .sort((a, b) => (a.number ?? Infinity) - (b.number ?? Infinity) || a.id - b.id)
  if (mine.length === 0) {
    return [{ key: 'none', label: '—', tone: 'none', title: 'No radar found on this code yet, so nothing to sync to' }]
  }
  return mine.map(radar => {
    const { text, tone, title, reason } = describeSync(radar)
    const pinName = shortName(radar.pin?.note)
    return {
      key: radar.id, tone,
      label: mine.length > 1 ? `${radar.number ?? '?'}${pinName ? ` ${pinName}` : ''} · ${text}` : text,
      title: `Radar ${radarLabel(radar)}${radar.pin?.note ? ` (${radar.pin.note})` : ''}: ${reason ? `${reason}. ` : ''}${title}`,
    }
  })
}

// The table shows codes with a radar, found or tentative. A code with none is folded away unless
// it is selected, or its search is at work on it (queued, searching or fitting).
const BUSY = new Set(['due', 'searching', 'fitting'])

export function splitCodes(codes, selectedIid) {
  const shown = []
  const folded = []
  for (const code of codes ?? []) {
    const keep = code.radars > 0 || code.tentative > 0 || code.iid === selectedIid
      || BUSY.has(code.search?.state)
    ;(keep ? shown : folded).push(code)
  }
  return { shown, folded }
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

// Where the search stands on a code, in a few words; describeSearch has the detail.
export function searchWord(code) {
  if (!code.search) return '—'
  if (code.search.state === 'gathering') return 'Waiting for traffic'
  return BUSY.has(code.search.state) ? 'Searching' : 'Up to date'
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
  if (search.fit_as_soon_as_eligible === true) return 'Search last reported: fit pacing bypassed; CPU headroom not sampled'
  const share = 1 / (1 + search.idle_factor)
  const free = search.free_cpu == null ? 'free CPU unknown' : `${Math.round(search.free_cpu * 100)} % CPU free`
  return `Search: ${free}, working ${Math.round(share * 100)} % of the time`
}
