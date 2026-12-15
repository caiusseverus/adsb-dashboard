import { formatKm, radarLabel } from './radarList.js'
import { codeName } from './codeName.js'

// The radar page's overview: what is heard, what is found, how it is tracked, and what needs a
// look. Built from the codes list and the radar list as the page already reads them.
//
// Only firm findings go in the attention list. A radar out of sync is counted, not listed:
// at night every code hears only a handful of aircraft and most radars hold or drop out for
// hours, so a code-wide traffic figure cannot tell a fault from a quiet sky (on 14 Dec at
// 02:40, a "5 aircraft heard" test would have flagged 47 of 68 radars).

export const STALE_FIT_S = 24 * 3600 // a confirmed radar without a usable fit for this long is listed

// A radar's own sync in one word, as describeSync in radarList.js reads it.
export function syncState(radar) {
  const sync = radar.sync
  if (!sync) return 'notFollowed'
  if (sync.usable) return 'locked'
  if (sync.present) return sync.holdover ? 'holding' : 'acquiring'
  return 'searching'
}

export const SYNC_LABELS = {
  locked: 'locked',
  holding: 'holding',
  acquiring: 'acquiring',
  searching: 'searching',
  notFollowed: 'not followed',
}

function hours(seconds) {
  const h = Math.floor(seconds / 3600)
  return h < 48 ? `${h} h` : `${Math.floor(h / 24)} days`
}

// What needs a look, one entry per radar, firmest first: pins the fits disagree with, then
// radars gone quiet. A radar with both has both reasons in its entry (texts, in that order).
export function attentionItems(codes, radars, now) {
  const byIid = new Map((codes ?? []).map(code => [code.iid, code]))
  const items = []
  for (const radar of radars ?? []) {
    if (!radar.confirmed) continue
    const pin = radar.pin
    if (pin && (pin.overridden || pin.fits_elsewhere || !pin.agrees)) {
      items.push({
        radar, kind: 'pin', rank: 0, order: -pin.distance_km,
        // Every radar's sync measures from its place: its pin, unless the fits override it. Until
        // 15 Dec 2026 only the radar a code's timing followed was said to measure from either.
        text: pin.overridden
          ? `Its fits sit ${formatKm(pin.distance_km)} from its pin, far beyond their spread, so its sync measures from its fitted place. Check the pin.`
          : `Its fits sit ${formatKm(pin.distance_km)} from its pin${pin.fits_elsewhere ? ', clear of their spread' : ''}. Its sync still measures from the pin.`,
      })
    }
    const quiet = now - radar.last_seen
    if (quiet > STALE_FIT_S) {
      const code = byIid.get(radar.iid)
      const heard = !code?.last_heard ? `code ${codeName(radar.iid)} is not heard now`
        : `code ${codeName(radar.iid)} heard ${code.aircraft} aircraft in the last 5 min`
      items.push({
        radar, kind: 'stale', rank: 1, order: -quiet,
        text: `No usable fit for ${hours(quiet)}; ${heard}. Its radar may have stopped transmitting, or the search no longer finds it.`,
      })
    }
  }
  const byRadar = new Map()
  for (const item of items.sort((a, b) => a.rank - b.rank || a.order - b.order)) {
    const entry = byRadar.get(item.radar.id)
    if (entry) {
      entry.kinds.push(item.kind)
      entry.texts.push(item.text)
    } else {
      const { radar } = item
      byRadar.set(radar.id, { id: radar.id, iid: radar.iid, label: radarLabel(radar), note: radar.pin?.note ?? null, kinds: [item.kind], texts: [item.text] })
    }
  }
  return [...byRadar.values()]
}

function median(values) {
  if (values.length === 0) return null
  const sorted = [...values].sort((a, b) => a - b)
  const middle = Math.floor(sorted.length / 2)
  return sorted.length % 2 ? sorted[middle] : (sorted[middle - 1] + sorted[middle]) / 2
}

export function summariseOverview(codes, radars, now) {
  const summary = { codes: null, radars: null, sync: null, traffic: null, attention: [] }
  if (codes) {
    // Heard: a reply in the last 5 minutes. The codes list also carries codes known only from
    // their radars, models or searches; those are counted apart, not as heard.
    const heard = codes.filter(code => code.last_heard != null)
    const withRadars = heard.filter(code => code.radars > 0).length
    const tentativeOnly = heard.filter(code => !code.radars && code.tentative > 0).length
    summary.codes = {
      heard: heard.length, withRadars, tentativeOnly, background: heard.length - withRadars - tentativeOnly,
      silent: codes.length - heard.length,
    }
  }
  if (radars) {
    const confirmed = radars.filter(radar => radar.confirmed)
    const pinned = confirmed.filter(radar => radar.pin)
    summary.radars = {
      confirmed: confirmed.length,
      tentative: radars.length - confirmed.length,
      pinned: pinned.length,
      // The Codes table's measure: fitted place within 5 km of the pin (pin.agrees). Fits that
      // sit clear of their own spread from the pin are a separate, finer test, counted apart.
      pinsWithin: pinned.filter(radar => radar.pin.agrees).length,
      pinsClear: pinned.filter(radar => radar.pin.fits_elsewhere || radar.pin.overridden).length,
    }
    const sync = { locked: 0, holding: 0, acquiring: 0, searching: 0, notFollowed: 0 }
    for (const radar of confirmed) sync[syncState(radar)] += 1
    summary.sync = sync
  }
  if (codes && radars) {
    const found = new Set(radars.filter(radar => radar.confirmed).map(radar => radar.iid))
    const aircraft = codes.filter(code => found.has(code.iid)).map(code => code.aircraft ?? 0)
    if (aircraft.length) summary.traffic = { least: Math.min(...aircraft), median: median(aircraft), most: Math.max(...aircraft) }
    summary.attention = attentionItems(codes, radars, now)
  }
  return summary
}
