import { fmtBytes } from './format.js'

const MB = 1024 ** 2
const DAY_S = 86_400
const SILENT_S = 10        // as the label in the header
const WORKER_QUIET_S = 30  // the radar worker reports every few seconds

/** A length of time in its largest unit: "42 s", "5 min", "3 h", "2 days". */
export function forTime(seconds) {
  if (seconds < 90) return `${Math.floor(seconds)} s`
  if (seconds < 90 * 60) return `${Math.floor(seconds / 60)} min`
  if (seconds < 2 * DAY_S) return `${Math.floor(seconds / 3600)} h`
  return `${Math.floor(seconds / DAY_S)} days`
}

function receiver(r) {
  if (!r) return ['wait', 'Starting.']
  const age = r.last_message_age_s
  const last = age == null ? 'No messages yet.' : `Last message ${forTime(age)} ago.`
  if (r.connected === false) return ['bad', `Cannot connect to ${r.source}. ${last}`]
  if (age == null || age >= SILENT_S) return ['bad', `No messages from ${r.source}. ${last}`]
  return ['ok', `Receiving messages from ${r.source}.`]
}

function recording({ state, reason, saved_s_ago: ago }) {
  const last = ago == null ? ' Nothing saved since the server started.' : ` Last saved ${forTime(ago)} ago.`
  const why = reason ? `: ${reason}` : ''
  switch (state) {
    case 'ok': return ['ok', ago == null ? 'Saving every minute.' : `Saving every minute.${last}`]
    case 'starting': return ['wait', 'Starting. The first save comes within a minute or two.']
    case 'partial': return ['warn', `Some data is not being saved${why}.`]
    case 'failing': return ['bad', `Not saving${why}.${last}`]
    case 'late': return ['bad', `Saving has stalled.${last}`]
    default: return ['bad', `Saving has stopped. Restart the dashboard.${last}`]
  }
}

function radar(r) {
  if (!r) return ['wait', 'Starting.']
  if (!r.enabled) return ['off', 'Turned off.']
  if (!r.connected) {
    const next = r.restart_in_s == null ? '' : ` Starting again in ${Math.ceil(r.restart_in_s)} s.`
    return ['bad', `Not running${r.reason ? `: ${r.reason}` : ''}.${next}`]
  }
  if (r.answered_s_ago > WORKER_QUIET_S) return ['bad', `Not answering for ${forTime(r.answered_s_ago)}.`]
  return ['ok', 'Running.']
}

function disk({ disk_free_bytes: free, disk_total_bytes: total }) {
  if (free == null) return null
  const text = `${fmtBytes(free)} free of ${fmtBytes(total)}.`
  if (free < MB) return ['bad', `Full. ${text}`]
  if (free < 1024 * MB) return ['warn', `Nearly full. ${text}`]
  return ['ok', text]
}

function memory({ mem_available_mb: free, mem_total_mb: total, memory_level: level }) {
  if (free == null) return null
  const text = `${fmtBytes(free * MB)} free of ${fmtBytes(total * MB)}.`
  // The server keeps less when memory is short; only the last step takes data off the pages.
  return level === 'critical' ? ['warn', `Very low. ${text} Shorter trails and fewer details are kept.`] : ['ok', text]
}

function temperature({ cpu_temp_c: heat, throttle }) {
  if (heat == null) return null
  const text = `${Math.round(heat)} °C.`
  if (throttle?.currently_throttled) return ['warn', `${text} The processor is slowed down.`]
  if (heat >= 80) return ['warn', `${text} Too hot. Improve the cooling.`]
  return ['ok', throttle?.throttling_occurred ? `${text} The processor has been slowed down since it was switched on.` : text]
}

function power({ throttle }) {
  if (!throttle) return null
  if (throttle.under_voltage) return ['warn', 'Too low. Use a stronger power supply.']
  return ['ok', throttle.under_voltage_occurred ? 'Good now, but has been too low since it was switched on.' : 'Good.']
}

function backup(b, now) {
  if (!b) return ['wait', 'Not known yet.']
  if (!b.enabled) return ['off', 'Turned off. Choose a folder in Settings.']
  const newest = b.files.length ? Math.max(...b.files.map(f => f.ts)) : null
  const last = newest == null ? 'No backups yet.' : `Last backup ${forTime(Math.max(0, now - newest))} ago.`
  if (b.last_error) return ['bad', `Failed: ${b.last_error.reason}. ${last}`]
  // One is made each night, so two days without one is a night missed.
  if (newest != null && now - newest > 2 * DAY_S) return ['warn', last]
  return [newest == null ? 'wait' : 'ok', last]
}

function backupCheck(backups, error, now) {
  const known = backups && backup(backups, now)
  if (!error) return known ?? backup(null)
  // What was read before may no longer hold, unless it was a fault already or backups are off.
  if (known && (known[0] === 'bad' || known[0] === 'off')) return known
  return ['warn', `Could not be checked: ${error.replace(/\.$/, '')}.${known ? ` When last checked: ${known[1]}` : ''}`]
}

/**
 * What the Status page says of each part, most important first: { name, state, text }.
 * state: ok, warn, bad, off (turned off) or wait (not known yet). A part this machine
 * cannot measure is left out.
 */
export function healthChecks(health, { backups, backupError, slowDecoder } = {}) {
  const host = health.host
  return [
    ['Receiver', receiver(health.receiver)],
    ['Recording', recording(health.recording)],
    ['Radar', radar(health.radar)],
    ['Decoder', slowDecoder ? ['warn',
      'Running in slow mode, which uses more processor time. Reinstall or update the dashboard to fix this.'] : null],
    ['Disk', disk(host)],
    ['Memory', memory(host)],
    ['Temperature', temperature(host)],
    ['Power', power(host)],
    ['Backup', backupCheck(backups, backupError, health.time)],
  ].filter(([, result]) => result).map(([name, [state, text]]) => ({ name, state, text }))
}

const names = checks => checks.map(c => c.name.toLowerCase()).join(', ')

/** One line for all of it. */
export function verdict(checks) {
  const bad = checks.filter(c => c.state === 'bad')
  const warn = checks.filter(c => c.state === 'warn')
  if (bad.length) return { state: 'bad', text: `Not working: ${names(bad)}` }
  if (warn.length) return { state: 'warn', text: `Needs attention: ${names(warn)}` }
  if (checks.some(c => c.state === 'wait' && c.name !== 'Backup')) return { state: 'wait', text: 'Starting' }
  return { state: 'ok', text: 'Everything is working' }
}

/** "Grew by 84 MB in 7 days.", or null while there is nothing to compare with. */
export function growthText(growth) {
  if (!growth) return null
  const { bytes, days } = growth
  const time = days === 1 ? '1 day' : `${days} days`
  if (Math.abs(bytes) < MB) return `No growth in ${time}.`
  return `${bytes > 0 ? 'Grew' : 'Shrank'} by ${fmtBytes(Math.abs(bytes))} in ${time}.`
}
