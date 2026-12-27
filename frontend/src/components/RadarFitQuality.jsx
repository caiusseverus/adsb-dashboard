import styles from './RadarFitQuality.module.css'

export const QUALITY_SERIES = [
  ['score', 'Local quality', '#ff91b2'],
  ['support', 'Aircraft support', '#f4c565'],
  ['geometry', 'Geometry', '#65c5fa'],
  ['consistency', 'Fit consistency', '#70dcb4'],
]

export default function RadarFitQuality({ point }) {
  const { quality: q, evidence: e } = point
  const ready = q?.status === 'ready' && Number.isFinite(q.score)

  return (
    <div className={styles.quality} aria-label="Local fit quality">
      <div className={styles.title}>
        <strong>Local quality</strong>
        {ready ? <b>{Math.round(q.score)} / 100</b>
          : q?.status === 'warming' ? <span>Needs 3 hours of data</span>
            : <span>No data for this fit</span>}
      </div>
      {ready && QUALITY_SERIES.slice(1).map(([key, label, color]) => (
        <div key={key} className={styles.metric}>
          {label}
          <span><i style={{ width: (q[key] ?? 0) + '%', background: color }} /></span>
          <b>{Number.isFinite(q[key]) ? Math.round(q[key]) : '—'}</b>
        </div>
      ))}
      {e?.v === 1 && <p>{e.aircraft} aircraft · {e.sweeps} sweeps · {e.median_arc_deg.toFixed(1)}° median sweep arc</p>}
      <small>50 is typical for this radar.</small>
    </div>
  )
}
