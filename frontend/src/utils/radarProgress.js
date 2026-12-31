import { codeName } from './codeName.js'
import { fmtPeriod } from './format.js'

// How far a new installation has come in finding its radars, step by step, and what the search is
// doing now. No times are promised: they depend on the traffic.

export const FITS_NEEDED = 3   // as the backend confirms a radar (radar/tracks.py)
export const RADARS_TO_START = 3 // confirmed radars, from which the page is no longer about starting up

const count = (n, word) => `${n.toLocaleString('en-GB')} ${word}${n === 1 ? '' : 's'}`

/** Whether the first radars are still being found. radars: the list, or null until read. */
export const isStarting = radars => radars != null && radars.filter(radar => radar.confirmed).length < RADARS_TO_START

/** How much of what its first search needs a code has collected, 0 to 1; null if not known. */
export function collected(search, overall) {
  if (!search || !overall?.min_bursts || !overall?.min_span_s) return null
  return Math.min(1, search.bursts / overall.min_bursts, search.span_s / overall.min_span_s)
}

/** What the search is doing now, in one line, or null if it has not reported. */
export function describeSearchNow(codes, overall, now) {
  if (!codes || !overall) return null
  const busy = codes.find(code => code.search?.state === 'searching' || code.search?.state === 'fitting')
  const queue = codes.filter(code => code.search?.state === 'due').length
  const parts = [
    busy ? `Working on code ${codeName(busy.iid)}` : queue > 0 ? 'Pausing between codes' : 'Listening',
    queue > 0 && `${count(queue, 'code')} waiting`,
    `last report ${fmtPeriod(Math.max(0, now - overall.ts))} ago`,
  ]
  return parts.filter(Boolean).join(' · ')
}

function collecting(codes, overall) {
  const ready = codes.filter(code => code.search && (code.search.state !== 'gathering' || code.search.last))
  if (ready.length > 0) {
    const rest = codes.length - ready.length
    return { state: 'done', text: `${ready.length} of ${count(codes.length, 'code')} ${ready.length === 1 ? 'has' : 'have'} enough.${rest > 0 ? ' Quiet codes take longer.' : ''}`, ready }
  }
  let best = null
  for (const code of codes) {
    const share = collected(code.search, overall)
    if (share != null && (best == null || share > best.share)) best = { share, search: code.search }
  }
  if (!best) return { state: 'wait', text: 'Not known until the search reports.', ready }
  const text = best.search.bursts >= overall.min_bursts
    ? `${Math.floor(best.search.span_s / 60)} of ${Math.round(overall.min_span_s / 60)} minutes on the busiest codes.`
    : `${best.search.bursts.toLocaleString('en-GB')} of ${overall.min_bursts.toLocaleString('en-GB')} groups of replies on the busiest code.`
  return { state: 'now', share: best.share, text, ready }
}

function searching(ready) {
  if (ready.length === 0) return { state: 'wait', text: 'Starts when a code has enough replies.' }
  const done = ready.filter(code => code.search.last).length
  return {
    state: done === ready.length ? 'done' : 'now', share: done / ready.length,
    text: `${done} of ${count(ready.length, 'code')} searched at least once.`,
  }
}

function confirming(radars) {
  const located = radars.filter(radar => radar.confirmed).length
  const fits = radars.filter(radar => !radar.confirmed).map(radar => Math.min(radar.fits, FITS_NEEDED))
  const need = `Each needs ${FITS_NEEDED} separate fits.`
  if (located === 0 && fits.length === 0) return { state: 'wait', text: need }
  const parts = [located > 0 && `${count(located, 'radar')} confirmed`, fits.length > 0 && `${count(fits.length, 'possible radar')}`]
  const most = Math.max(0, ...fits)
  return {
    state: 'now', share: located > 0 ? Math.min(1, located / RADARS_TO_START) : most / FITS_NEEDED,
    text: `${parts.filter(Boolean).join(', ')}. ${need}${located === 0 ? ` The furthest has ${most}.` : ''}`,
  }
}

/**
 * The steps to the first radars, or null when there is nothing to show: the lists have not been read,
 * or enough radars are confirmed. Each step: key, label, text, state (done, now, wait or problem) and
 * share, 0 to 1, where it can be measured. placed: whether the receiver's location is set.
 */
export function radarProgress({ codes, search, radars, placed = true, locating = false }) {
  if (!codes || !isStarting(radars)) return null
  const collect = collecting(codes, search)
  const followed = radars.filter(radar => radar.confirmed && radar.sync?.usable).length
  return [
    codes.length > 0
      ? { key: 'hear', label: 'Hear radar codes', state: 'done', text: `${count(codes.length, 'code')} heard.` }
      : { key: 'hear', label: 'Hear radar codes', state: 'now', text: 'None yet. Aircraft must be in range and the receiver connected.' },
    !placed && { key: 'place', label: 'Know where the receiver is', state: 'problem', text: 'Set its location in Settings. No radar can be found without it.' },
    { key: 'collect', label: 'Collect replies', state: collect.state, share: collect.share, text: collect.text },
    { key: 'search', label: 'Search each code', ...searching(collect.ready) },
    { key: 'confirm', label: 'Confirm radars', ...confirming(radars) },
    locating && {
      key: 'locate', label: 'Locate aircraft', state: followed > 0 ? 'now' : 'wait',
      text: followed > 0 ? `${count(followed, 'radar')} followed. More radars place more aircraft.` : 'Starts when confirmed radars are followed.',
    },
  ].filter(Boolean)
}
