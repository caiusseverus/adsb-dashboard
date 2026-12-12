// Order follows the data path from the receiver to the solver.
const STAGES = [
  ['decoder_queue_messages', 'messages before decoding'],
  ['radar_queue_events', 'in the backend radar queue'],
  ['client_queue_events', 'waiting to be sent to the worker'],
  ['client_write_events', 'while being sent to the worker'],
  ['solver_queue_frames', 'frames in the position solver queue'],
]

// Returns null when nothing was lost or the backend does not report losses.
// A null stage is unknown (an older worker), so it is never shown as a zero.
export function describeEventLosses(losses) {
  if (!losses) return null
  const parts = STAGES
    .filter(([key]) => Number(losses[key]) > 0)
    .map(([key, label]) => `${Number(losses[key]).toLocaleString('en-GB')} ${label}`)
  if (parts.length === 0) return null
  const events = Number(losses.radar_events_total) || 0
  return {
    title: events > 0
      ? `${events.toLocaleString('en-GB')} radar events lost since the last restart`
      : 'Radar data lost since the last restart',
    detail: parts.join(' · '),
  }
}

// Radar is off when the worker is not connected: say why. Older backends do
// not report availability, and are taken to be fine.
export function describeRadarOff(radarCore) {
  if (!radarCore || radarCore.available !== false) return null
  return {
    title: 'Radar is off',
    detail: `${radarCore.unavailable_reason || 'the radar worker is not connected'}. The rest of the dashboard carries on; radar resumes when the worker is back.`,
  }
}
