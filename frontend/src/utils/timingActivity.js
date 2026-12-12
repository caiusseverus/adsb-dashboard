// Fixed receiver-time bins keep bursts together as the window advances.
export function activityPath(arrivals, nowUs, windowS) {
  const widthUs = 250_000
  const end = Math.floor(nowUs / widthUs)
  const bins = new Array(windowS * 4 + 1).fill(0)
  for (const time of arrivals) {
    const index = bins.length - 1 + Math.floor(time / widthUs) - end
    if (index >= 0 && index < bins.length) bins[index]++
  }
  const scale = 20 / Math.max(1, ...bins)
  return bins.map((count, i) => count ? `M${i} 21v-${count * scale}` : '').join('')
}
