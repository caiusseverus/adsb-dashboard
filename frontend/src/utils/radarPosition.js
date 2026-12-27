// One quality measure of the fits, in up to `slots` equal stretches of time of at least an hour each:
// the median and the middle half (band) of the fits in each. A stretch without fits has neither, so
// that the line breaks there.
export function qualitySlots(points, measure, slots = 60) {
  const rated = (points ?? []).filter(point => Number.isFinite(point.quality?.[measure]))
  if (!rated.length) return []
  const start = rated[0].ts
  const width = Math.max(3600, (rated.at(-1).ts - start) / slots)
  const groups = []
  for (const point of rated) {
    const slot = Math.min(slots - 1, Math.floor((point.ts - start) / width));
    (groups[slot] ??= []).push(point.quality[measure])
  }
  return Array.from(groups, (values, slot) => {
    const row = { ts: start + (slot + 0.5) * width, fits: values?.length ?? 0, middle: null, band: null }
    if (!values) return row
    values.sort((a, b) => a - b)
    const at = share => {
      const place = share * (values.length - 1)
      const below = Math.floor(place)
      return values[below] + (place - below) * ((values[below + 1] ?? values[below]) - values[below])
    }
    return { ...row, middle: at(0.5), band: [at(0.25), at(0.75)] }
  })
}
