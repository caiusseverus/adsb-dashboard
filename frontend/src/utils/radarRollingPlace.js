function observedPoints(rows, values) {
  if (!Array.isArray(rows)) return []
  let breakBeforeNext = true
  const points = []
  for (const row of rows) {
    const offsets = values(row)
    if (!Number.isFinite(row?.ts) || row.ts <= 0 || row.ts > 8.64e12 || !offsets) {
      breakBeforeNext = true
      continue
    }
    points.push({ ts: row.ts, ...offsets, newSegment: breakBeforeNext || row.new_segment !== false })
    breakBeforeNext = false
  }
  return points
}

export function rollingPlacePoints(detail) {
  if (detail?.relative_to !== 'pin' || !detail.pin) return []
  return observedPoints(detail.rolling_place_history, row =>
    Number.isFinite(row?.distance_km) && row.distance_km >= 0 ? { value: row.distance_km } : null)
}

export function rollingPlaceTrail(detail) {
  if (detail?.relative_to !== 'pin' && detail?.relative_to !== 'place') return []
  if (detail.relative_to === 'pin' && !detail.pin) return []
  return observedPoints(detail.rolling_place_history, row =>
    Number.isFinite(row?.east_km) && Math.abs(row.east_km) <= 40100
      && Number.isFinite(row.north_km) && Math.abs(row.north_km) <= 20100
      ? { east_km: row.east_km, north_km: row.north_km } : null)
}

export function rollingPlaceBreaks(points) {
  return points.map((point, index) => {
    if (index === 0 || point.newSegment) return true
    const gap = point.ts - points[index - 1].ts
    return gap <= 0 || gap > 7200
  })
}
