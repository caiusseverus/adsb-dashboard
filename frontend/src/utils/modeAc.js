import { fromReceiver } from './radarList.js'

export const MODE_AC_PATH = '/api/radar/mode-ac'

// Preserve the fit for diagnostics. Only the display and the pin editor use the pin.
export function modeAcSite(track) {
  const pin = track.pin_lat == null ? null : { lat: track.pin_lat, lon: track.pin_lon, note: track.pin_note }
  return { ...track, modeAc: true, pin, place: pin ?? { lat: track.lat, lon: track.lon } }
}

export function modeAcPinRequest(site, pin) {
  const path = MODE_AC_PATH + '/' + encodeURIComponent(site.id) + '/pin'
  return { path, options: pin
    ? { method: 'PUT', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(pin) }
    : { method: 'DELETE' } }
}

// Proximity is a visual clue only. Even identical sites may have different beams.
export function closestModeS(site, radars) {
  let nearest = null
  for (const radar of radars ?? []) {
    if (!radar.confirmed) continue
    const point = radar.pin ?? radar.place ?? radar
    const range = fromReceiver(site.place, point.lat, point.lon)
    if (range && (!nearest || range.km < nearest.km)) nearest = { radar, km: range.km }
  }
  return nearest
}
