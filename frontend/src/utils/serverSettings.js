// The fields of the server's settings. `name` is the server's name for each.
// type: text, number, switch, choice, country or secret (can be replaced, is never shown).
export const BEAST_FIELDS = [
  { name: 'MODE_AC_RADAR_ENABLED', label: 'Find radars with Mode A/C (Beast splitter only)', type: 'switch' },
  { name: 'BEAST_CONTROL', label: 'Send commands to a hardware Beast', type: 'switch' },
  { name: 'BEAST_DF_FILTER', label: 'Receive only DF11, DF17 and DF18 for Mode S', type: 'switch' },
  { name: 'BEAST_CLASSIC', label: 'This port uses a Beast Classic listener (B)', type: 'switch' },
  { name: 'BEAST_SUPPRESS_045', label: 'Suppress DF0, DF4 and DF5', type: 'switch' },
  { name: 'BEAST_MODE_AC', label: 'Request Mode A/C messages', type: 'switch' },
  { name: 'BEAST_CRC', label: 'Check CRC', type: 'switch' },
  { name: 'BEAST_FEC', label: 'Correct single-bit errors', type: 'switch' },
  { name: 'BEAST_VERBATIM', label: 'Request verbatim messages', type: 'switch' },
]

export const RECEIVER_FIELDS = [
  { name: 'BEAST_HOST', label: 'Address', type: 'text', wide: true },
  { name: 'BEAST_PORT', label: 'Port', type: 'number' },
  { name: 'HOME_COUNTRY', label: 'Home country', type: 'country' },
  { name: 'RECEIVER_ALT_FT', label: 'Antenna height above sea level (ft)', type: 'number', placeholder: 'ground' },
  ...BEAST_FIELDS,
]

export const MLAT_FIELDS = [
  { name: 'MLAT_SERVERS', label: 'Sources', type: 'text', wide: true, placeholder: 'ADSBx@localhost:30158' },
]

export const ALERT_FIELDS = [
  { name: 'NTFY_URL', label: 'ntfy address', type: 'secret', wide: true, placeholder: 'https://ntfy.sh/your-topic' },
  { name: 'NOTIFY_EMAIL_TO', label: 'Email to', type: 'text', wide: true },
  { name: 'NOTIFY_EMAIL_FROM', label: 'Email from', type: 'text', wide: true },
  { name: 'NOTIFY_SMTP_HOST', label: 'Mail server', type: 'text', wide: true },
  { name: 'NOTIFY_SMTP_PORT', label: 'Mail server port', type: 'number' },
  { name: 'NOTIFY_SMTP_USER', label: 'Mail user name', type: 'text' },
  { name: 'NOTIFY_SMTP_PASS', label: 'Mail password', type: 'secret' },
]

export const MORE_GROUPS = [
  { title: 'Aircraft', fields: [
    { name: 'AIRCRAFT_TIMEOUT', label: 'Remove an aircraft after (seconds without a message)', type: 'number' },
    { name: 'MAX_RANGE_NM', label: 'Ignore positions beyond (nm)', type: 'number' },
    { name: 'RARE_THRESHOLD', label: 'A type is rare below (aircraft)', type: 'number' },
    { name: 'GHOST_FILTER_MSGS', label: 'Messages needed before an aircraft is recorded', type: 'number' },
    { name: 'MLAT_FUSION', label: 'Combine MLAT positions', type: 'choice', options: [
      ['none', 'Use the newest'], ['spike_filter', 'Drop jumps'], ['weighted', 'Weighted average'], ['kalman', 'Smoothed track']] },
  ] },
  { title: 'Storage and memory', fields: [
    { name: 'MINUTE_STATS_RETENTION_DAYS', label: 'Keep details by the minute (days)', type: 'number' },
    { name: 'DAILY_AIRCRAFT_SEEN_RETENTION_DAYS', label: 'Keep the daily list of aircraft (days)', type: 'number' },
    { name: 'EVENT_RETENTION_DAYS', label: 'Keep events (days)', type: 'number' },
    { name: 'HIRES_MAX_AGE_S', label: 'Keep detailed tracks in memory (hours)', type: 'number', per: 3600 },
    { name: 'HIRES_MAX_POINTS', label: 'Most track points in memory', type: 'number', placeholder: 'no limit' },
    { name: 'TERRAIN_ENABLED', label: 'Download terrain around the receiver', type: 'switch' },
  ] },
  { title: 'readsb on this computer', fields: [
    { name: 'INGEST_MODE', label: 'Decode messages with', type: 'choice', options: [
      ['beast', 'The dashboard'], ['readsb', 'readsb'], ['hybrid', 'readsb for positions, the dashboard for the rest']] },
    { name: 'READSB_STATS_ENABLED', label: 'Read receiver figures from readsb', type: 'switch' },
    { name: 'READSB_JSON_DIR', label: 'readsb folder', type: 'text', wide: true },
    { name: 'AIRSPY_STATS_PATH', label: 'Airspy figures file', type: 'text', wide: true },
  ] },
]

/** What a field shows for the server's value. */
export function fieldText({ type, per = 1 }, value) {
  if (type === 'switch') return !!value
  return value == null || type === 'secret' ? '' : String(type === 'number' ? value / per : value)
}

/** What is sent for a field's text; '' goes back to the default. */
export function fieldValue({ type, per = 1 }, text) {
  if (type === 'switch') return text
  const trimmed = text.trim()
  return type === 'number' && per !== 1 && trimmed && Number.isFinite(Number(trimmed)) ? String(Math.round(Number(trimmed) * per)) : trimmed
}

const ENDPOINT = ['BEAST_HOST', 'BEAST_PORT']

/** The unsaved edits after one more. values: what the server has. */
export function draftAfter(draft, field, value, values, { receiver = false, saving = false } = {}) {
  const { [field.name]: _, ...rest } = draft
  // During a save the old value counts as an edit too: it undoes what is being saved.
  const next = !saving && value === fieldText(field, values[field.name]) ? rest : { ...rest, [field.name]: value }
  if (receiver && ENDPOINT.includes(field.name)) {
    // An opt-in is only valid for the address and port where it was made; back at those, it is as it was saved.
    const moved = ENDPOINT.some(name => name in next)
    for (const key of ['BEAST_CONTROL', 'BEAST_CLASSIC', 'MODE_AC_RADAR_ENABLED']) {
      if (!(key in values)) continue
      if (moved && (saving || values[key])) next[key] = false
      else delete next[key]
    }
  }
  return next
}

/** The edits still unsaved after `sent` was saved: those made meanwhile. values: what the server now has. */
export function unsavedAfter(draft, sent, fields, values) {
  return Object.fromEntries(fields.filter(({ name }) => name in draft && draft[name] !== sent[name])
    .filter(field => draft[field.name] !== fieldText(field, values[field.name]))
    .map(({ name }) => [name, draft[name]]))
}

/** The server names settings by their own names; the page by their labels. */
export function inLabels(message, fields) {
  const field = fields.find(({ name }) => message.startsWith(name + ' '))
  return field ? field.label + message.slice(field.name.length) : message
}

export const CONNECTION = {
  messages: { ok: true, text: 'Connected, receiving messages' },
  silent: { ok: false, text: 'Connected, but no messages arrived in 5 seconds. Check the port and the antenna.' },
  refused: { ok: false, text: 'The computer answered but refused the connection. Check the port and that the receiver program is running.' },
  not_found: { ok: false, text: 'No computer with this name was found. Check the address, or use its IP address.' },
  no_answer: { ok: false, text: 'No answer. Check the address and that the computer is on.' },
}
