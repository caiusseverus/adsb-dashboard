import { useMemo } from 'react'
import styles from './MlatScorecard.module.css'

/**
 * Aggregate per-aircraft mlat_sources data into per-network totals.
 * Returns an array of { source, fixes, spikes, spikeRate, medianResidual, quality }
 * sorted by quality descending.
 */
function aggregateSources(aircraft) {
  const totals = {}   // source → { fixes, spikes, residuals[], qualities[], aircraft_count }

  for (const ac of aircraft) {
    const srcs = ac.mlat_sources
    const quals = ac.mlat_quality
    if (!srcs) continue
    for (const [src, stats] of Object.entries(srcs)) {
      if (!totals[src]) totals[src] = { fixes: 0, spikes: 0, residuals: [], qualities: [], aircraft_count: 0 }
      totals[src].fixes  += stats.fixes  ?? 0
      totals[src].spikes += stats.spikes ?? 0
      totals[src].aircraft_count += 1
      if (stats.median_residual != null) totals[src].residuals.push(stats.median_residual)
      if (quals?.[src] != null)          totals[src].qualities.push(quals[src])
    }
  }

  return Object.entries(totals)
    .map(([source, d]) => {
      const attempted = d.fixes + d.spikes
      const spikeRate = attempted > 0 ? d.spikes / attempted : 0
      const sorted    = [...d.residuals].sort((a, b) => a - b)
      const n         = sorted.length
      const medianRes = n > 0 ? sorted[Math.floor(n / 2)] : null
      // p10/p90 only meaningful with enough samples
      const p10Res    = n >= 5 ? sorted[Math.floor(n * 0.10)] : null
      const p90Res    = n >= 5 ? sorted[Math.floor(n * 0.90)] : null
      const quality   = d.qualities.length > 0
        ? d.qualities.reduce((s, v) => s + v, 0) / d.qualities.length
        : null
      return { source, fixes: d.fixes, spikes: d.spikes, spikeRate, medianRes, p10Res, p90Res, quality, aircraft_count: d.aircraft_count }
    })
    .filter(d => d.fixes + d.spikes > 0)
    .sort((a, b) => (b.quality ?? 0) - (a.quality ?? 0))
}

function qualityColor(q) {
  if (q == null) return '#8b949e'
  if (q >= 0.9)  return '#3fb950'   // green
  if (q >= 0.7)  return '#e3b341'   // amber
  return '#f85149'                   // red
}

function qualityBar(q) {
  const pct = q != null ? Math.round(q * 100) : 0
  const color = qualityColor(q)
  return (
    <div className={styles.barTrack}>
      <div className={styles.barFill} style={{ width: `${pct}%`, background: color }} />
      <span className={styles.barLabel} style={{ color }}>{q != null ? `${pct}%` : '—'}</span>
    </div>
  )
}

export default function MlatScorecard({ aircraft }) {
  // useMemo must be called unconditionally — early return is on rows, not aircraft
  const rows = useMemo(() => aggregateSources(aircraft ?? []), [aircraft])
  if (!rows.length) return <p className={styles.note}>No network samples available for tracked aircraft.</p>

  return (
    <div className={styles.card}>
      <div className={styles.note}>Counts include tracked aircraft with samples from each network. An aircraft can appear on several networks even when its current position comes from ADS-B.</div>
      <table className={styles.table}>
        <thead>
          <tr>
            <th>Network</th>
            <th className={styles.right}>Aircraft sampled</th>
            <th className={styles.right}>Accepted fixes</th>
            <th className={styles.right}>Spike&nbsp;rate</th>
            <th className={styles.right}>Median residual</th>
            <th className={styles.quality}>Quality</th>
          </tr>
        </thead>
        <tbody>
          {rows.map(row => (
            <tr key={row.source}>
              <td className={styles.name}>{row.source}</td>
              <td className={styles.right}>{row.aircraft_count}</td>
              <td className={styles.right}>{row.fixes.toLocaleString()}</td>
              <td className={styles.right} style={{ color: row.spikeRate > 0.05 ? '#f85149' : '#8b949e' }}>
                {(row.spikeRate * 100).toFixed(1)}%
                {row.spikes > 0 && <span className={styles.spikeCount}> ({row.spikes})</span>}
              </td>
              <td className={styles.right}>
                <span style={{ color: row.medianRes == null ? '#8b949e' : row.medianRes > 1 ? '#e3b341' : '#3fb950' }}>
                  {row.medianRes != null ? `${row.medianRes.toFixed(2)} nm` : '—'}
                </span>
                {row.p10Res != null && (
                  <div className={styles.residualRange}>
                    P10–P90 {row.p10Res.toFixed(2)}–{row.p90Res.toFixed(2)} nm
                  </div>
                )}
              </td>
              <td className={styles.quality}>{qualityBar(row.quality)}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  )
}
