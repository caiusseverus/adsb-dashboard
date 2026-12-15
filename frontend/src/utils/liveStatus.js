export function liveStatus(connected, awaiting, elapsed, receiverAge) {
  if (!connected) return 'Reconnecting…'
  if (awaiting) return 'Waiting for data'
  if (elapsed >= 10) return 'Stale'
  if (elapsed >= 3) return 'Delayed'
  if (!Number.isFinite(receiverAge)) return 'Awaiting receiver'
  if (receiverAge + elapsed >= 10) return 'Feed silent'
  return 'Live'
}

export function measurementAge(age, elapsed) {
  if (!Number.isFinite(age)) return null
  return Math.round((Math.max(0, age) + elapsed) * 10) / 10
}

export function positionLabel(ac) {
  if (ac.lat == null || ac.lon == null) return 'NO POS'
  if (ac.pos_source === 'mlat' || (!ac.pos_source && ac.mlat)) return 'MLAT'
  return ac.pos_confident ? 'ADS-B' : 'EST'
}
