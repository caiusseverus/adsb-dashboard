// What an aircraft says about its flight beyond speed and height, in words.

const MODES = { autopilot: 'Autopilot', lnav: 'LNAV', vnav: 'VNAV', althold: 'Altitude hold', approach: 'Approach' }

/** The engaged autopilot modes, or null for none. "tcas" comes with them but is no autopilot mode. */
export function autopilotModes(modes) {
  return Object.keys(MODES).filter(mode => modes?.includes(mode)).map(mode => MODES[mode]).join(', ') || null
}

/** Selected altitudes come in steps of 16 and 32 ft, but are set in hundreds. */
export const selectedAltitude = feet => (feet == null ? null : Math.round(feet / 100) * 100)

export function rollAngle(degrees) {
  if (degrees == null) return null
  const whole = Math.round(Math.abs(degrees))
  return whole === 0 ? 'Wings level' : `${whole}° ${degrees < 0 ? 'left' : 'right'}`
}

export function turnRate(perSecond) {
  if (perSecond == null) return null
  const rate = Math.abs(perSecond).toFixed(1)
  return rate === '0.0' ? 'Straight' : `${rate}°/s ${perSecond < 0 ? 'left' : 'right'}`
}

// NACp, DO-260B table 2-69: the true position is within this of the one sent, 95 % of the time.
const ACCURACY = ['unknown', '10 nm', '4 nm', '2 nm', '1 nm', '0.5 nm', '0.3 nm', '0.1 nm', '0.05 nm', '30 m', '10 m', '3 m']

export function gpsAccuracy(nacp) {
  const limit = ACCURACY[nacp]
  if (!limit) return null
  return nacp === 0 ? 'Unknown' : `Within ${limit}`
}

const EMITTER = {
  A1: 'Light, under 7 t', A2: 'Small, 7 to 34 t', A3: 'Large, 34 to 136 t', A4: 'Large, strong wake', A5: 'Heavy, over 136 t',
  A6: 'High performance', A7: 'Helicopter',
  B1: 'Glider', B2: 'Balloon or airship', B3: 'Parachutist', B4: 'Ultralight', B6: 'Drone', B7: 'Spacecraft',
  C1: 'Emergency vehicle', C2: 'Service vehicle', C3: 'Obstacle', C4: 'Obstacles', C5: 'Line obstacle',
}
/** The category sent in ADS-B, or null where the aircraft gives none (A0) or a reserved one. */
export const emitterCategory = code => EMITTER[code] ?? null
