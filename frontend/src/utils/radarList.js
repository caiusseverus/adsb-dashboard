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
