// One definition for every page, and the one the server stores: sector 0 covers 0° up to 10°.
export const SECTORS = 36
export function sectorIndex(bearing) {
  return ((Math.floor(bearing / 10) % SECTORS) + SECTORS) % SECTORS
}

/** What a sector covers, such as "090–100°". */
export function sectorLabel(index, sectors = SECTORS) {
  const text = edge => String(Math.round(edge * 360 / sectors)).padStart(3, '0')
  return text(index) + '–' + text(index + 1) + '°'
}

/** `extremes` are the server's counts and furthest ranges of every match, when `points` are a sample:
 * [sector, MLAT, height band, count, furthest]. */
export function coverageSectors(points, extremes) {
  const buckets = Array.from({ length: SECTORS }, () => [])
  for (const point of points) {
    if (!Number.isFinite(point[0]) || !Number.isFinite(point[1]) || point[1] <= 0) continue
    buckets[sectorIndex(point[0])].push(point)
  }
  return buckets.map((samples, i) => {
    samples.sort((a, b) => a[1] - b[1])
    const count = samples.length
    const percentile = p => {
      if (!count) return null
      const rank = (count - 1) * p
      const lo = Math.floor(rank)
      return samples[lo][1] + (samples[Math.ceil(rank)][1] - samples[lo][1]) * (rank - lo)
    }
    const all = extremes?.filter(row => row[0] === i)
    const counted = rows => rows.reduce((sum, row) => sum + row[3], 0)
    return {
      bearing: i * 10 + 5, label: sectorLabel(i), samples, count: all ? counted(all) : count,
      median: percentile(0.5), p95: percentile(0.95), p99: percentile(0.99),
      max: all ? (all.length ? Math.max(...all.map(row => row[4])) : null) : samples.at(-1)?.[1] ?? null,
      mlat: all ? counted(all.filter(row => row[1])) : samples.filter(p => p[8]).length,
      direct: all ? counted(all.filter(row => !row[1])) : samples.filter(p => p[8] === 0 || p[8] === false).length,
    }
  })
}

// Bilinear interpolation also handles the receiver lying between four cells
// on the even-sized grids served by /api/terrain/grid.
function groundMetres({ grid_n: n, elevations }, x, y) {
  const left = Math.min(n - 2, Math.max(0, Math.floor(x)))
  const top = Math.min(n - 2, Math.max(0, Math.floor(y)))
  const row = r => {
    const index = r * n + left
    return Math.max(0, elevations[index]) * (1 - x + left) +
      Math.max(0, elevations[index + 1]) * (x - left)
  }
  return row(top) * (1 - y + top) + row(top + 1) * (y - top)
}

export function terrainProfile(grid, bearing, antennaM, refract) {
  if (!grid || !(grid.step_nm > 0) || !(grid.grid_n >= 2) ||
      grid.elevations?.length !== grid.grid_n ** 2) return []
  const half = (grid.grid_n - 1) / 2
  const angle = bearing * Math.PI / 180
  const receiverM = groundMetres(grid, half, half) + antennaM
  const radiusM = 6371000 * (refract ? 4 / 3 : 1)
  const profile = []
  let slope = -Infinity
  // Project terrain into the receiver's tangent plane. The highest intervening
  // elevation angle defines the minimum visible aircraft altitude at each range.
  for (let i = 0; i <= 2 * half; i++) {
    const cells = i / 2
    const range = cells * grid.step_nm
    const ground = groundMetres(grid, half + cells * Math.sin(angle), half - cells * Math.cos(angle))
    const distance = range * 1852
    const drop = distance ** 2 / (2 * radiusM)
    if (distance) slope = Math.max(slope, (ground - receiverM - drop) / distance)
    const required = distance ? receiverM + slope * distance + drop : receiverM
    profile.push({ range, groundFt: ground / 0.3048, requiredFt: required / 0.3048 })
  }
  return profile
}
