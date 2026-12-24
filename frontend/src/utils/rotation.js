// A radar's turn in the units that link timing to angle: a timing error of t ms at a period of
// P s is 360 t / (1000 P) degrees of the sweep.

export function rotationFacts(periodS) {
  if (!(periodS > 0)) return null
  const degPerS = 360 / periodS
  return { rpm: 60 / periodS, degPerS, msPerDeg: 1000 / degPerS }
}

export function msToDeg(ms, periodS) {
  return periodS > 0 ? (ms * 360) / (1000 * periodS) : null
}

// " (0.75°)" after a time in ms, or nothing without a period.
export function degSuffix(ms, periodS) {
  const deg = msToDeg(Math.abs(ms), periodS)
  return deg == null ? '' : ` (${deg < 1 ? deg.toFixed(2) : deg.toFixed(1)}°)`
}
