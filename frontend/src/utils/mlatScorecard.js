function median(values) {
  const sorted = [...values].sort((a, b) => a - b)
  const n = sorted.length
  if (!n) return null
  return (sorted[Math.floor((n - 1) / 2)] + sorted[Math.floor(n / 2)]) / 2
}

/**
 * Total each network's per-aircraft samples, best agreement first.
 * median_residual is the network's distance from the other networks, itself
 * left out and its delay removed; delay_s is how far it runs behind them, and
 * delay_removed_s how much of that is taken off its fixes. A network never compared with two others has no quality.
 */
export function aggregateSources(aircraft) {
  const totals = {}
  for (const ac of aircraft) {
    for (const [source, stats] of Object.entries(ac.mlat_sources ?? {})) {
      const t = totals[source] ??= { fixes: 0, spikes: 0, residuals: [], delays: [], corrected: false, aircraft_count: 0 }
      t.fixes  += stats.fixes  ?? 0
      t.spikes += stats.spikes ?? 0
      t.aircraft_count += 1
      if (stats.median_residual != null) t.residuals.push(stats.median_residual)
      if (stats.delay_s != null) t.delays.push(stats.delay_s)
      if (stats.delay_removed_s > 0) t.corrected = true
    }
  }

  return Object.entries(totals)
    .map(([source, { residuals, delays, ...counts }]) => {
      const sorted = residuals.sort((a, b) => a - b)
      const n = sorted.length
      const medianRes = median(sorted)
      return {
        source,
        ...counts,
        spikeRate: counts.spikes / Math.max(1, counts.fixes + counts.spikes),
        compared: n,
        medianRes,
        delay: median(delays),
        // p10/p90 only meaningful with enough samples
        p10Res: n >= 5 ? sorted[Math.floor(n * 0.10)] : null,
        p90Res: n >= 5 ? sorted[Math.floor(n * 0.90)] : null,
        // 0 nm → 100 %, 0.5 nm → 67 %, 1 nm → 50 %
        quality: medianRes == null ? null : 1 / (1 + medianRes),
      }
    })
    .filter(d => d.fixes + d.spikes > 0)
    .sort((a, b) => (b.quality ?? -1) - (a.quality ?? -1))
}
