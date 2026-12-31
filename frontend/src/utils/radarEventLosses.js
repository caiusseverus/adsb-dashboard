// Order follows the data path from the receiver to the worker and back.
const STAGES = [
  ['decoder_queue_messages', 'messages before decoding'],
  ['radar_queue_events', 'in the radar queue'],
  ['client_queue_events', 'waiting to be sent to the radar service'],
  ['client_write_events', 'while being sent to the radar service'],
  ['worker_output_messages', 'results on the way back from the radar service'],
]
// Lost by a full queue; the other stages also lose data when the connection breaks.
const QUEUES = ['decoder_queue_messages', 'radar_queue_events', 'client_queue_events']

// Returns null when nothing was lost or the backend does not report losses.
// A missing or null stage is unknown, so it is never shown as a zero.
export function describeEventLosses(losses) {
  if (!losses) return null
  const parts = STAGES
    .filter(([key]) => Number(losses[key]) > 0)
    .map(([key, label]) => `${Number(losses[key]).toLocaleString('en-GB')} ${label}`)
  if (parts.length === 0) return null
  const cause = QUEUES.some(key => Number(losses[key]) > 0)
    ? 'the system is overloaded' : 'the link to the radar service is failing or too slow'
  return { title: `Radar data is being lost: ${cause}`, detail: parts.join(' · ') }
}

// Whether more was lost between two reports. A count that fell means the server or the radar
// service restarted; one that was missing before says nothing about when the loss happened.
export function stillLosing(before, now) {
  return STAGES.some(([key]) => before?.[key] != null && Number(now?.[key]) > Number(before[key]))
}

// Radar is off when the worker is not connected: say why. Older backends do
// not report availability, and are taken to be fine.
export function describeRadarOff(radarCore) {
  if (!radarCore || radarCore.available !== false) return null
  const reason = radarCore.unavailable_reason || 'The radar service is not running. It restarts by itself'
  return { title: 'Radar is off', detail: `${reason[0].toUpperCase()}${reason.slice(1)}.` }
}
