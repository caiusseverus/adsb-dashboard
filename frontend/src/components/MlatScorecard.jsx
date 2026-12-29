import { useMemo } from 'react'
import { aggregateSources } from '../utils/mlatScorecard'
import DataTable from './DataTable'
import styles from './MlatScorecard.module.css'
import { NEUTRAL } from '../utils/theme'

function qualityColor(q) {
  if (q == null) return NEUTRAL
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

const COLUMNS = [
  { key: 'source', label: 'Network', value: row => row.source },
  { key: 'aircraft', label: 'Aircraft', num: true, value: row => row.aircraft_count },
  { key: 'fixes', label: 'Positions used', num: true, value: row => row.fixes, cell: row => row.fixes.toLocaleString() },
  { key: 'spikes', label: 'Rejected', num: true, value: row => row.spikeRate, cell: row => (
    <span style={{ color: row.spikeRate > 0.05 ? '#f85149' : undefined }}>
      {(row.spikeRate * 100).toFixed(1)}%{row.spikes > 0 && <span className={styles.spikeCount}> ({row.spikes})</span>}
    </span>
  ) },
  { key: 'delay', label: 'Delay', title: 'Seconds behind the other networks. Once corrected, its positions are placed at the time they are from.', num: true, value: row => row.delay, cell: row => <>
    {formatDelay(row.delay)}
    {row.corrected && <div className={styles.residualRange}>corrected</div>}
  </> },
  { key: 'distance', label: 'Difference', num: true, value: row => row.medianRes, cell: row => <>
    <span style={{ color: row.medianRes == null ? NEUTRAL : row.medianRes > 1 ? '#e3b341' : '#3fb950' }}>
      {row.medianRes != null ? `${row.medianRes.toFixed(2)} nm` : '—'}
    </span>
    {row.compared > 0 && <div className={styles.residualRange}>{row.compared} aircraft compared</div>}
    {row.p10Res != null && <div className={styles.residualRange}>Usual range {row.p10Res.toFixed(2)}–{row.p90Res.toFixed(2)} nm</div>}
  </> },
  { key: 'quality', label: 'Quality', value: row => row.quality, cell: row => qualityBar(row.quality) },
]

export default function MlatScorecard({ aircraft }) {
  // useMemo must be called unconditionally — early return is on rows, not aircraft
  const rows = useMemo(() => aggregateSources(aircraft ?? []), [aircraft])
  if (!rows.length) return <p className={styles.note}>No MLAT data.</p>

  return (
    <div className={styles.card}>
      <div className={styles.note}>Quality compares each network’s positions with those of the others, for aircraft placed by at least three networks.</div>
      <DataTable label="MLAT networks" columns={COLUMNS} rows={rows} rowKey={row => row.source} />
    </div>
  )
}
