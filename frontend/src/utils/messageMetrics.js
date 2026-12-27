import { codeName } from './codeName.js'

const sources = { 6: 'ADS-B', 5: 'ADS-R/TIS-B', 4: 'All-Call', 3: 'Mode S', 0: 'Other' }

export const metrics = {
  time: { label: 'Message age', unit: 's', read: (e, now) => (now - e.arrival_us) / 1e6, radius: true },
  bearing: { label: 'Bearing', unit: '°', read: e => e.bearing_deg, angle: true, colour: [0, 360] },
  range: { label: 'Range', unit: 'nm', read: e => e.range_nm, radius: true, colour: [0, 250] },
  signal: { label: 'Signal', unit: 'dBFS', read: e => e.signal_dbfs, radius: true, colour: [-45, 0] },
  age: { label: 'Position age', unit: 's', read: e => e.position_age_s, radius: true, colour: [0, 30] },
  altitude: { label: 'Altitude', unit: 'ft', read: e => e.altitude_ft, radius: true, colour: [0, 45000] },
  speed: { label: 'Ground speed', unit: 'kt', read: e => e.ground_speed_kt, radius: true, colour: [0, 600] },
  track: { label: 'Ground track', unit: '°', read: e => e.track_deg, angle: true, colour: [0, 360] },
  verticalRate: { label: 'Vertical rate', unit: 'ft/min', read: e => e.vertical_rate_fpm, colour: [-4000, 4000] },
  interval: { label: 'Message interval', unit: 'ms', read: e => e.interval_us == null ? null : e.interval_us / 1000, radius: true, colour: [0, 500] },
  elevation: { label: 'Elevation', unit: '°', read: e => e.elevation_deg, radius: true, colour: [0, 90] },
  slant: { label: 'Slant range', unit: 'nm', read: e => e.slant_range_nm, radius: true, colour: [0, 250] },
  df: { label: 'Message type', read: e => e.df, format: v => 'DF' + v },
  iid: { label: 'Radar code', read: e => e.iid, format: codeName },
  source: { label: 'Source', read: e => e.source_class, format: v => sources[v] ?? 'Other' },
  length: { label: 'Message length', read: e => e.msg_len, format: v => v + ' B' },
  icao: { label: 'Aircraft', read: e => e.icao, colourOnly: true },
  fixed: { label: 'Fixed colour', colourOnly: true },
}

// Keep filter controls and frame selection in the same units as the axes.
// The first two legacy maximums (range, position age) use zero for unlimited.
export const intervals = [
  ['bearing', 0, 360], ['range', 0, 2000], ['signal', -127.5, 0], ['age', 0, 3600], ['time', 0, 30],
  ['altitude'], ['speed', 0], ['track', 0, 360], ['verticalRate'], ['interval', 0],
  ['elevation', -90, 90], ['slant', 0],
].map(([key, min, max]) => {
  const { label, unit, angle, read } = metrics[key]
  const suffix = key[0].toUpperCase() + key.slice(1)
  const lower = angle ? 0 : null
  const upper = angle ? 360 : key === 'range' || key === 'age' ? 0 : null
  return { key, label, unit, read, from: 'min' + suffix, to: 'max' + suffix, min, max, circular: angle, lower, upper }
})
