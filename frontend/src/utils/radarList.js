export function radarLabel(radar) {
  return radar.number == null ? `${radar.iid}` : `${radar.iid}-${radar.number}`
}

export function formatKm(km) {
  if (km == null) return '—'
  return km < 1 ? `${Math.round(km * 1000)} m` : `${km.toFixed(1)} km`
}

export function formatAgo(ts, now) {
  const minutes = Math.max(0, Math.floor((now - ts) / 60))
  if (minutes < 1) return 'just now'
  if (minutes < 60) return `${minutes} min ago`
  if (minutes < 48 * 60) return `${Math.floor(minutes / 60)} h ago`
  return `${Math.floor(minutes / 1440)} days ago`
}

export function describePin(radar) {
  if (!radar.pin) return { text: 'No pin', tone: 'none' }
  const name = radar.pin.note ? `${radar.pin.note}, ` : ''
  const tone = radar.pin.agrees && !radar.pin.fits_elsewhere ? 'good' : 'warn'
  const elsewhere = radar.pin.fits_elsewhere ? ', fits sit elsewhere' : ''
  return { text: `${name}${formatKm(radar.pin.distance_km)} from pin${elsewhere}`, tone }
}

export function countRadars(radars) {
  const confirmed = radars.filter(radar => radar.confirmed)
  const codes = new Set(confirmed.map(radar => radar.iid)).size
  return `${confirmed.length} confirmed on ${codes} code${codes === 1 ? '' : 's'} · ${radars.length - confirmed.length} tentative`
}

// Takes "52.3316, 4.7178", as copied from a map. Returns null if it is not a position.
export function parsePosition(text) {
  const match = /^\s*(-?\d+(?:\.\d+)?)\s*[,\s]\s*(-?\d+(?:\.\d+)?)\s*$/.exec(text)
  if (!match) return null
  const [lat, lon] = [Number(match[1]), Number(match[2])]
  return Math.abs(lat) <= 90 && Math.abs(lon) <= 180 ? { lat, lon } : null
}

// Pins belong to radars; a code takes the pin of the radar its timing follows.
export function pinRequest(radar, pin) {
  const headers = { 'Content-Type': 'application/json' }
  const path = `/api/radar/tracks/${radar.id}/pin`
  return pin
    ? { path, options: { method: 'PUT', headers, body: JSON.stringify(pin) } }
    : { path, options: { method: 'DELETE' } }
}

// Where a code's timing measures from: the pin of the radar it follows, else that radar's fitted place.
// The other of the two, if there is one, is given as the reference to compare against.
export function timedRadarSite(radars, iid) {
  const radar = radars?.find(row => row.iid === iid && row.timing)
  if (!radar) return null
  const place = { status: 'LOCALISED', lat: radar.lat, lon: radar.lon, source: 'place', label: radarLabel(radar) }
  if (!radar.pin) return { site: place, reference: null }
  return { site: { ...place, lat: radar.pin.lat, lon: radar.pin.lon, source: 'pin' }, reference: place }
}
