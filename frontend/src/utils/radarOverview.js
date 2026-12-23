import { formatKm, radarLabel } from './radarList.js'

// What needs a look among the radars, built from the radar list as the page already reads it.
//
// Only firm findings go in the attention list. A radar out of sync is not listed:
// at night every code hears only a handful of aircraft and most radars hold or drop out for
// hours, so a code-wide traffic figure cannot tell a fault from a quiet sky (on 14 Dec at
// 02:40, a "5 aircraft heard" test would have flagged 47 of 68 radars).

export const STALE_FIT_S = 24 * 3600 // a confirmed radar without a usable fit for this long is listed

export function hours(seconds) {
  const h = Math.floor(seconds / 3600)
  return h < 48 ? `${h} h` : `${Math.floor(h / 24)} days`
}

// What needs a look, one entry per radar, firmest first: pins the fits disagree with, then
// radars gone quiet. A radar with both has both reasons in its entry (texts, in that order).
export function attentionItems(radars, now) {
  const items = []
  for (const radar of radars ?? []) {
    if (!radar.confirmed) continue
    const pin = radar.pin
    if (pin && (pin.overridden || pin.fits_elsewhere || !pin.agrees)) {
      items.push({
        radar, kind: 'pin', rank: 0, order: -pin.distance_km,
        text: `Estimated ${formatKm(pin.distance_km)} from its pin. Check the pin.`,
      })
    }
    const quiet = now - radar.last_seen
    if (quiet > STALE_FIT_S) {
      items.push({
        radar, kind: 'stale', rank: 1, order: -quiet, quietS: quiet,
        text: `Not located for ${hours(quiet)}. It may have stopped transmitting.`,
      })
    }
  }
  const byRadar = new Map()
  for (const item of items.sort((a, b) => a.rank - b.rank || a.order - b.order)) {
    const entry = byRadar.get(item.radar.id)
    if (entry) {
      entry.kinds.push(item.kind)
      entry.texts.push(item.text)
      entry.quietS ??= item.quietS
    } else {
      const { radar } = item
      byRadar.set(radar.id, { id: radar.id, iid: radar.iid, label: radarLabel(radar), note: radar.pin?.note ?? null, kinds: [item.kind], texts: [item.text], quietS: item.quietS })
    }
  }
  return [...byRadar.values()]
}
