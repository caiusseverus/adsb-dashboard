// The class of a type is a code of three marks: airframe, engines, kind of engine. "L2J" has two jets.
// Those with no engine stand for other things, by the letter alone.
const NO_ENGINE = {
  L: 'Glider or ultralight', B: 'Balloon or airship', G: 'Gyrocopter', P: 'Powered parachute',
  D: 'Drone', T: 'Ground station', V: 'Ground vehicle', '-': 'Unknown type',
}
const AIRFRAME = { H: 'Helicopter', A: 'Amphibian', G: 'Gyrocopter', S: 'Seaplane', T: 'Tiltrotor', R: 'Tiltrotor' }
const ENGINE = { P: 'piston', T: 'turboprop', J: 'jet', E: 'electric' }

/** That code in words: "2-engine jet", "Helicopter, 2-engine turboprop". Any other stays as it is. */
export function describeCategory(code) {
  const [, frame, engines, kind] = /^(.)([\dC])(.)$/.exec(code ?? '') ?? []
  if (engines === '0' && NO_ENGINE[frame]) return NO_ENGINE[frame]
  if (!ENGINE[kind] || (frame !== 'L' && !AIRFRAME[frame])) return code
  const power = `${engines === 'C' ? 'Coupled' : `${engines}-engine`} ${frame === 'H' && kind === 'T' ? 'turbine' : ENGINE[kind]}`
  return frame === 'L' ? power : `${AIRFRAME[frame]}, ${power}`
}

const WAKE = { L: 'Light', M: 'Medium', H: 'Heavy', J: 'Super' }
/** The wake turbulence category in words. */
export const wakeName = wtc => WAKE[wtc] ?? wtc
