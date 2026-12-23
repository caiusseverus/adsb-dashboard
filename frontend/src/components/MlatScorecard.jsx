import { useMemo } from 'react'
import { aggregateSources } from '../utils/mlatScorecard'
import styles from './MlatScorecard.module.css'

function qualityColor(q) {
  if (q == null) return '#8b949e'
  if (q >= 0.9)  return '#3fb950'   // green
  if (q >= 0.7)  return '#e3b341'   // amber
  return '#f85149'                   // red
}

function formatDelay(s) {
  if (s == null) return '—'
  const text = s.toFixed(1)
  return `${Number(text) === 0 ? '0.0' : s > 0 ? `+${text}` : text} s`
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
      <div className={styles.note}>Counts include tracked aircraft with samples from each network. An aircraft can appear on several networks even when its current position comes from ADS-B. Quality compares each network with the middle position of the others, leaving itself out, on aircraft that at least three networks place at the same time. Delay is how many seconds a network’s fixes arrive behind the others (negative means ahead); it does not lower the quality. A steady delay of 2 s or more is corrected: those fixes are placed at the time they are really from.</div>
      <table className={styles.table}>
        <thead>
          <tr>
            <th>Network</th>
            <th className={styles.right}>Aircraft sampled</th>
            <th className={styles.right}>Accepted fixes</th>
            <th className={styles.right}>Spike&nbsp;rate</th>
            <th className={styles.right}>Delay</th>
            <th className={styles.right}>Distance from others</th>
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
                {formatDelay(row.delay)}
                {row.corrected && <span className={styles.delayCorrected}> corrected</span>}
              </td>
              <td className={styles.right}>
                <span style={{ color: row.medianRes == null ? '#8b949e' : row.medianRes > 1 ? '#e3b341' : '#3fb950' }}>
                  {row.medianRes != null ? `${row.medianRes.toFixed(2)} nm` : '—'}
                </span>
                {row.compared > 0 && (
                  <div className={styles.residualRange}>{row.compared} aircraft compared</div>
                )}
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
