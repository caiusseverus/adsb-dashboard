import { memo } from 'react'
import { SKY_PALETTE, signalColor } from '../utils/skyHistory'
import styles from '../pages/SkyView.module.css'

export const SkyAnalysis = memo(function SkyAnalysis({ data, analysis, mode, limits }) {
  if (!data.points.length) return <p role="status">No positions recorded in this period.</p>
  const { peak, bands, sectors } = analysis
  const maxBand = Math.max(1, ...bands.map(b => b.count))
  const density = mode === 'density'
  return <section className={styles.analysis} aria-label="Sky reception analysis">
    <div className={styles.summary}>
      <strong>Last {data.hours} h</strong>
      <span>{data.points.length.toLocaleString()} {data.total > data.points.length && 'of ' + data.total.toLocaleString()} positions</span>
      {data.observed_hours < data.hours && <span>data for {data.observed_hours} of {data.hours} h</span>}
    </div>
    <div className={styles.summary}>
      <span>{density ? 'Positions' : 'Signal (dBFS)'}</span>
      <span>{density ? 0 : limits[0].toFixed(1)}</span>
      <span className={styles.ramp} style={{background: 'linear-gradient(to right,' + SKY_PALETTE.join(',') + ')'}} />
      <span>{density ? peak.toLocaleString() : limits[1].toFixed(1)}</span>
      {!density && <span>Grey: no signal reading</span>}
    </div>
    <div className={styles.breakdown}>
      <div>
        <h3>Positions by elevation</h3>
        {bands.map(b => <div key={b.label} className={styles.barRow}>
          <span>{b.label}</span>
          <i style={{ width: (100 * b.count / maxBand) + '%' }} />
          <span>{b.count.toLocaleString()}</span>
        </div>)}
      </div>
      <div>
        <h3>Signal by direction</h3>
        {sectors.map(s => <div key={s.label} className={styles.sector}>
          <b>{s.label}</b>
          <span style={{background: signalColor(s.median, limits)}} />
          <span>{s.median == null ? '—' : s.median.toFixed(1) + ' dBFS'}</span>
          <span>{s.signals.length.toLocaleString()} positions</span>
        </div>)}
      </div>
    </div>
  </section>
})
