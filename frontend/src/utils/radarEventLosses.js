// Order follows the data path from the receiver to the worker.
const STAGES = [
  ['decoder_queue_messages', 'messages before decoding'],
  ['radar_queue_events', 'in the radar queue'],
  ['client_queue_events', 'waiting to be sent to the radar service'],
  ['client_write_events', 'while being sent to the radar service'],
]

// Returns null when nothing was lost or the backend does not report losses.
// A missing or null stage is unknown, so it is never shown as a zero.
export function describeEventLosses(losses) {
  if (!losses) return null
  const parts = STAGES
    .filter(([key]) => Number(losses[key]) > 0)
    .map(([key, label]) => `${Number(losses[key]).toLocaleString('en-GB')} ${label}`)
  if (parts.length === 0) return null
  return { title: 'Radar data is being lost: the system is overloaded', detail: parts.join(' · ') }
}

// Whether more was lost between two reports. A count that fell means the server restarted.
export function stillLosing(before, now) {
  return STAGES.some(([key]) => before && Number(now?.[key]) > Number(before[key]))
}

// Radar is off when the worker is not connected: say why. Older backends do
// not report availability, and are taken to be fine.
export function describeRadarOff(radarCore) {
  if (!radarCore || radarCore.available !== false) return null
  const reason = radarCore.unavailable_reason || 'The radar service is not running. It restarts by itself'
  return { title: 'Radar is off', detail: `${reason[0].toUpperCase()}${reason.slice(1)}.` }
}
