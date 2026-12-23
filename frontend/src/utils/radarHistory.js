import { formatKm, radarLabel } from './radarList.js'
import { codeName } from './codeName.js'

// The words for the radar change history (backend radar/history.py). Events hold figures, so
// the wording here can change without rewriting history.

const COMPASS = ['N', 'NE', 'E', 'SE', 'S', 'SW', 'W', 'NW']

function compass(from, to) {
  const north = to.lat - from.lat
  const east = (to.lon - from.lon) * Math.cos((from.lat * Math.PI) / 180)
  return COMPASS[Math.round(((Math.atan2(east, north) * 180 / Math.PI + 360) % 360) / 45) % 8]
}

function duration(seconds) {
  const hours = seconds / 3600
  if (hours < 48) return `${Math.round(hours)} h`
  return `${Math.round(hours / 24)} days`
}

function pinText(pin) {
  return pin.note ? pin.note : `${pin.lat.toFixed(4)}, ${pin.lon.toFixed(4)}`
}

function describePin({ old, new: now, moved_km: moved, fits }) {
  if (!old) return `Pin set: ${pinText(now)}.${fitsAgainst(fits)}`
  if (!now) return `Pin cleared (was ${pinText(old)}).`
  const parts = []
  if (moved != null && moved >= 0.005) parts.push(`moved ${formatKm(moved)}`)
  if ((old.note ?? null) !== (now.note ?? null)) parts.push(old.note && now.note ? `renamed from ${old.note} to ${now.note}` : now.note ? `named ${now.note}` : 'name removed')
  return `Pin ${parts.length ? parts.join(', ') : 'saved'}.${fitsAgainst(fits)}`
}

// How the fits sit against a new pin (history.py records it with each pin change).
function fitsAgainst(fits) {
  if (fits === 'clear') return ' The estimate is elsewhere.'
  return ''
}

// Who the event is about, as the list labels it: a radar, a code, or nothing (a restart).
export function eventSubject(event) {
  if (event.radar_id == null) return null
  if (event.number == null) return `${codeName(event.iid)} (possible)`
  return radarLabel(event)
}

export function describeEvent(event) {
  const d = event.detail ?? {}
  switch (event.kind) {
    case 'restarted':
      return 'Dashboard restarted.'
    case 'found':
      return 'Located.'
    case 'dropped':
      return d.confirmed ? 'Removed.' : 'No longer seen.'
    case 'merged':
      return `Same radar as ${d.into_number != null ? radarLabel({ iid: event.iid, number: d.into_number }) : 'another radar'}; merged.`
    case 'code_changed':
      return `Changed code from ${d.from_number != null ? radarLabel({ iid: d.from_iid, number: d.from_number }) : codeName(d.from_iid)}.`
    case 'pin':
      return describePin(d)
    case 'fits_left_pin':
      return `Estimate now ${formatKm(d.distance_km)} from the pin.`
    case 'fits_back_on_pin':
      return 'Estimate agrees with the pin again.'
    case 'place_moved':
      return `Estimate moved ${formatKm(d.moved_km)} ${compass(d.from, d.to)}.`
    case 'gone_quiet':
      return 'Not located for a day.'
    case 'fitting_again':
      return d.quiet_s != null ? `Located again after ${duration(d.quiet_s)}.` : 'Located again.'
    default:
      return 'Changed.'
  }
}

// Without those of a kind recorded until 15 Dec 2026, while each code's timing followed one of its radars.
export const shownEvents = events => events.filter(event => event.kind !== 'timing_switch')

// Events within the last `days`, newest first, as the API gives them.
export function recentEvents(events, now, days = 7) {
  return shownEvents(events ?? []).filter(event => now - event.ts <= days * 86400)
}

export function formatEventTime(ts, now) {
  const date = new Date(ts * 1000)
  const time = date.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })
  if (now - ts < 86400 && new Date(now * 1000).getDate() === date.getDate()) return time
  return `${date.toLocaleDateString([], { day: 'numeric', month: 'short' })} ${time}`
}
