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
  return { text: `${name}${formatKm(radar.pin.distance_km)} from pin`, tone: radar.pin.agrees ? 'good' : 'warn' }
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

// A code's own pin is kept with the code, because it also helps choose the code's period.
export function pinRequest(radar, pin) {
  const headers = { 'Content-Type': 'application/json' }
  if (radar.pin?.of_code && radar.pin.agrees) {
    const path = `/api/radar/iids/${radar.iid}`
    return pin
      ? { path: `${path}/manual-position`, options: { method: 'POST', headers, body: JSON.stringify(pin) } }
      : { path: `${path}/clear-manual-position`, options: { method: 'POST' } }
  }
  const path = `/api/radar/tracks/${radar.id}/pin`
  return pin
    ? { path, options: { method: 'PUT', headers, body: JSON.stringify(pin) } }
    : { path, options: { method: 'DELETE' } }
}
