// Emergency squawk codes and their ICAO labels.
export const EMERGENCY_SQUAWKS = {
  '7700': 'General emergency',
  '7600': 'Radio failure',
  '7500': 'Hijack',
}

// The emergency states an aircraft can report in words, as readsb names them.
export const EMERGENCY_STATES = {
  general: 'General emergency',
  lifeguard: 'Medical flight',
  minfuel: 'Low fuel',
  'minimum fuel': 'Low fuel',
  nordo: 'Radio failure',
  unlawful: 'Hijack',
  downed: 'Aircraft down',
  reserved: 'Emergency',
}
