/**
 * Pool consecutive burst gaps per aircraft before binning. Keep true gap
 * lengths, including missed-sweep multiples, without using family assignments.
 */
export function buildBurstIntervalHistogram(aircraft, binWidthMs, maxSeconds) {
  const binWidthUs = binWidthMs * 1000
  const binCount = Math.ceil(maxSeconds * 1e6 / binWidthUs)
  const counts = new Array(binCount).fill(0)
  let samples = 0
  let outside = 0
  let maxCount = 0

  for (const { arrivals_us: times } of aircraft) {
    if (!Array.isArray(times) || times.length < 2) continue
    const ordered = times.filter(Number.isFinite).sort((a, b) => a - b)
    for (let i = 1; i < ordered.length; i += 1) {
      const gapUs = ordered[i] - ordered[i - 1]
      if (gapUs <= 0) continue
      if (gapUs >= maxSeconds * 1e6) {
        outside += 1
        continue
      }
      const index = Math.floor(gapUs / binWidthUs)
      counts[index] += 1
      maxCount = Math.max(maxCount, counts[index])
      samples += 1
    }
  }

  const bins = counts.map((count, index) => ({
    intervalS: index * binWidthMs / 1000,
    count,
  }))
  // Close the last step at the axis limit.
  bins.push({ intervalS: maxSeconds, count: 0 })
  return { bins, samples, outside, maxCount }
}
