/**
 * The state of the live data, for the label in the header.
 *
 *   connected   — the browser's connection to the dashboard server is open
 *   lost        — that connection has failed or closed, so it is being retried
 *   awaiting    — connected, but no update has come on this connection yet
 *   elapsed     — seconds since the last update from the server
 *   receiverAge — seconds since the last receiver message, when that update was made
 */
export function liveStatus({ connected, lost, awaiting, elapsed, receiverAge }) {
  if (!connected) return lost ? 'Reconnecting…' : 'Connecting…'
  if (awaiting) return 'Waiting for data'
  if (elapsed >= 10) return 'Not updating'
  if (elapsed >= 3) return 'Delayed'
  if (!Number.isFinite(receiverAge)) return 'No receiver data'
  if (receiverAge + elapsed >= 10) return 'Receiver silent'
  return 'Live'
}

/** What the notice says about a state other than Live, or null when there is nothing to add. */
export function liveReason(status, { elapsed, receiverAge, source }) {
  const from = source ? ` from ${source}` : ''
  if (status === 'Reconnecting…') return 'Cannot reach the dashboard server. Retrying.'
  if (status === 'No receiver data') return `No messages received${from}`
  if (status === 'Receiver silent') return `Last message${from} ${Math.floor(receiverAge + elapsed)} s ago`
  return null
}

export function measurementAge(age, elapsed) {
  if (!Number.isFinite(age)) return null
  return Math.round((Math.max(0, age) + elapsed) * 10) / 10
}

export function positionLabel(ac) {
  if (ac.lat == null || ac.lon == null) return 'NO POSITION'
  if (ac.pos_source === 'mlat' || (!ac.pos_source && ac.mlat)) return 'MLAT'
  return ac.pos_confident ? 'ADS-B' : 'EST'
}
