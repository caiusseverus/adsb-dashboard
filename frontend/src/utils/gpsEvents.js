import { timestamp } from './events.js'

export const gpsLoss = drop => drop.kind === 'lost' ? 'Stopped sending its position' : 'Said its position was unsure'
export const gpsOutcome = drop => drop.active ? 'Still affected' : drop.recovered ? 'Recovered' : 'Not heard to recover'

export function gpsPlace({ lat, lon, range_nm: range, bearing_deg: bearing }) {
  const place = Math.abs(lat).toFixed(1) + '° ' + (lat < 0 ? 'S' : 'N') + ', ' + Math.abs(lon).toFixed(1) + '° ' + (lon < 0 ? 'W' : 'E')
  return range == null ? place : place + ' · ' + range + ' nm, ' + String(bearing).padStart(3, '0') + '° from here'
}

/** Said only when watching began after the start of the period shown. */
export const watchedSince = (since, start) =>
  since == null ? 'Watching has just begun.' : since > start ? 'Watched since ' + timestamp(since).slice(0, 16) + ' UTC.' : ''
