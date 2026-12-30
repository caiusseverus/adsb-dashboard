import test from 'node:test'
import assert from 'node:assert/strict'
import { forTime, growthText, healthChecks, verdict } from './systemHealth.js'

const GB = 1024 ** 3
const good = {
  time: 1_000_000,
  receiver: { source: 'pi:30005', connected: true, last_message_age_s: 0.1 },
  recording: { state: 'ok', reason: null, saved_s_ago: 20 },
  radar: { enabled: true, connected: true, answered_s_ago: 2, reason: null, restart_in_s: null },
  host: { disk_free_bytes: 20 * GB, disk_total_bytes: 32 * GB, mem_available_mb: 2000, mem_total_mb: 4000,
    memory_level: 'normal', cpu_temp_c: 55.2, throttle: { under_voltage: false, currently_throttled: false } },
}
const backups = { enabled: true, files: [{ ts: 1_000_000 - 3600 }], last_error: null }
const look = (changes, options = {}) => {
  const checks = healthChecks({ ...good, ...changes }, { backups, ...options })
  return { ...Object.fromEntries(checks.map(c => [c.name, c])), says: verdict(checks) }
}

test('all well', () => {
  const { says, ...parts } = look({})
  assert.deepEqual(says, { state: 'ok', text: 'Everything is working' })
  assert.ok(Object.values(parts).every(p => p.state === 'ok'))
  assert.equal(parts.Decoder, undefined)
})

test('a receiver that cannot be reached, has gone silent, or never spoke', () => {
  const of = receiver => look({ receiver: { source: 'pi:30005', ...receiver } })
  assert.equal(of({ connected: false, last_message_age_s: 300 }).Receiver.text, 'Cannot connect to pi:30005. Last message 5 min ago.')
  assert.equal(of({ connected: true, last_message_age_s: 42 }).Receiver.text, 'No messages from pi:30005. Last message 42 s ago.')
  assert.equal(of({ connected: true, last_message_age_s: null }).says.text, 'Not working: receiver')
  assert.equal(of({ connected: null, last_message_age_s: 1 }).Receiver.state, 'ok', 'readsb has no connection of its own')
})

test('a full disk stops recording and says so', () => {
  const page = look({
    recording: { state: 'failing', reason: 'the disk is full', saved_s_ago: 600 },
    host: { ...good.host, disk_free_bytes: 0 },
  })
  assert.equal(page.Recording.text, 'Not saving: the disk is full. Last saved 10 min ago.')
  assert.match(page.Disk.text, /^Full\./)
  const disk = free => look({ host: { ...good.host, disk_free_bytes: free } }).Disk
  assert.deepEqual([0, GB / 2, 2 * GB].map(free => disk(free).state), ['bad', 'warn', 'ok'])
  assert.match(disk(GB / 2).text, /^Nearly full\./)
  assert.equal(page.says.text, 'Not working: recording, disk')
})

test('every state of recording but ok, starting and partial is a fault', () => {
  const state = s => look({ recording: { state: s, reason: null, saved_s_ago: null } }).Recording.state
  assert.deepEqual(['ok', 'starting', 'partial', 'failing', 'late', 'stopped'].map(state),
    ['ok', 'wait', 'warn', 'bad', 'bad', 'bad'])
})

test('a radar worker that stopped, hangs, or is turned off', () => {
  const of = radar => look({ radar: { ...good.radar, ...radar } })
  assert.equal(of({ connected: false, reason: 'radar-core exited', restart_in_s: 4.2 }).Radar.text,
    'Not running: radar-core exited. Starting again in 5 s.')
  assert.equal(of({ answered_s_ago: 45 }).Radar.state, 'bad')
  assert.equal(of({ enabled: false, connected: false }).says.state, 'ok', 'off by choice is no fault')
})

test('heat, power and memory are warnings, and are left out where not measured', () => {
  const of = host => look({ host: { ...good.host, ...host } })
  assert.equal(of({ cpu_temp_c: 82 }).Temperature.state, 'warn')
  assert.equal(of({ throttle: { under_voltage: true } }).says.text, 'Needs attention: power')
  assert.equal(of({ throttle: { under_voltage_occurred: true } }).Power.state, 'ok')
  assert.equal(of({ memory_level: 'critical' }).Memory.state, 'warn')
  const pc = of({ cpu_temp_c: null, throttle: null, disk_free_bytes: null })
  assert.ok(!pc.Temperature && !pc.Power && !pc.Disk)
})

test('backups', () => {
  const of = (b, error) => look({}, { backups: b, backupError: error }).Backup
  assert.equal(of({ enabled: false, files: [] }).state, 'off')
  assert.equal(of({ ...backups, last_error: { reason: 'Cannot write to /mnt/usb' } }).text,
    'Failed: Cannot write to /mnt/usb. Last backup 60 min ago.')
  assert.equal(of({ ...backups, files: [{ ts: 1_000_000 - 3 * 86_400 }] }).state, 'warn')
  assert.equal(of(undefined, 'the server answered 500').state, 'warn')
  assert.equal(of(undefined).state, 'wait')
})

test('the slow decoder is a warning', () => {
  assert.equal(look({}, { slowDecoder: true }).says.text, 'Needs attention: decoder')
})

test('lengths of time and growth', () => {
  assert.deepEqual([0.4, 89, 90, 7200, 86_400, 3 * 86_400].map(forTime), ['0 s', '89 s', '1 min', '2 h', '24 h', '3 days'])
  assert.equal(growthText(null), null)
  assert.equal(growthText({ bytes: 84 * 1024 ** 2, days: 7 }), 'Grew by 84.0 MB in 7 days.')
  assert.equal(growthText({ bytes: -2 * 1024 ** 2, days: 1 }), 'Shrank by 2.0 MB in 1 day.')
  assert.equal(growthText({ bytes: 5000, days: 2 }), 'No growth in 2 days.')
})

test('a backup state that can no longer be read is not taken for good', () => {
  const page = look({}, { backupError: 'Server error (500)' })
  assert.equal(page.says.text, 'Needs attention: backup')
  assert.equal(page.Backup.text, 'Could not be checked: Server error (500). When last checked: Last backup 60 min ago.')
  assert.equal(look({}, { backups: { enabled: false, files: [] }, backupError: 'x' }).says.state, 'ok')
})
