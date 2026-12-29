// The radar floor on the live map: the lowest altitude at which four located radars have a clear
// line of sight, in cells round the receiver.

// One hue, stronger where the floor is higher, and not one of the aircraft's altitude colours.
// Drawn see-through, so that the map shows on both dark and light tiles.
const HUE = [232, 62, 150]
export const FLOOR_BANDS = [[2000, 0.04], [4000, 0.15], [6000, 0.26], [10_000, 0.37], [20_000, 0.48], [Infinity, 0.6]]
  .map(([upToFt, alpha]) => ({ upToFt, alpha, colour: `rgba(${HUE.join(', ')}, ${alpha})`,
    label: upToFt === Infinity ? 'higher or none' : upToFt.toLocaleString('en-GB') }))

// A cell's altitude: null outside the area, Infinity where there is no clear line up to 45,000 ft.
export function stepAltitude(step, stepFt) {
  if (!step) return null
  return step > 45_000 / stepFt ? Infinity : step * stepFt
}

// The picture of the floor, four bytes a cell, north row first.
export function floorPixels(rows, stepFt) {
  const size = rows.length
  const pixels = new Uint8ClampedArray(size * size * 4)
  rows.forEach((row, y) => row.forEach((step, x) => {
    const feet = stepAltitude(step, stepFt)
    if (feet == null) return
    pixels.set([...HUE, Math.round(FLOOR_BANDS.find(band => feet <= band.upToFt).alpha * 255)], (y * size + x) * 4)
  }))
  return pixels
}

const up = lat => Math.asinh(Math.tan(lat * Math.PI / 180))

// The altitude at a place, as stepAltitude gives it.
export function floorAt({ north, south, west, east, rows, step_ft: stepFt }, lat, lon) {
  const down = (up(north) - up(lat)) / (up(north) - up(south))
  const right = (lon - west) / (east - west) // the picture is there once, however often the map repeats
  if (!(down >= 0 && down < 1 && right >= 0 && right < 1)) return null
  return stepAltitude(rows[Math.floor(down * rows.length)][Math.floor(right * rows.length)], stepFt)
}

export function floorText(feet, radars) {
  if (feet == null) return null
  return feet === Infinity ? `Here: fewer than ${radars} radars up to 45,000 ft` : `Here: ${radars} radars from ${feet.toLocaleString('en-GB')} ft`
}
