import { memo } from 'react'
import { SKY_PALETTE, signalColor } from '../utils/skyHistory'
import styles from '../pages/SkyView.module.css'

function utc(ts) {
  return new Date(ts * 1000).toISOString().slice(5, 16).replace('T', ' ')
}

export const SkyAnalysis = memo(function SkyAnalysis({ data, analysis, mode, limits }) {
  if (!data.points.length) return <p role="status">No recorded positions for this interval.</p>
  const { peak, bands, sectors, dots } = analysis
  const maxBand = Math.max(1, ...bands.map(b => b.count))
  const density = mode === 'density'
  return <section className={styles.analysis} aria-label="Sky reception analysis">
    <div className={styles.summary}>
      <strong>All recorded traffic · {data.hours}h</strong>
      <span>{data.points.length.toLocaleString()} {data.total != null ? 'of ' + data.total.toLocaleString() : ''} observations loaded</span>
      {data.first_ts != null && <span>{utc(data.first_ts)} – {utc(data.last_ts)} UTC</span>}
      {data.observed_hours != null && <span>{data.observed_hours}/{data.hours} hours with data</span>}
      <span>{dots.length.toLocaleString()} at or above 0°</span>
    </div>
    <div className={styles.summary}>
      <span>{density ? 'Sample count · log scale' : mode === 'median' ? 'Median dBFS' : 'Signal · dBFS'}</span>
      {mode !== 'dots' && <span>2° × 1° cells</span>}
      <span>{density ? 0 : limits[0].toFixed(1)}</span>
      <span className={styles.ramp} style={{background: 'linear-gradient(to right,' + SKY_PALETTE.join(',') + ')'}} />
      <span>{density ? peak : limits[1].toFixed(1)}</span>
      {!density && <span>Grey = unknown signal</span>}
    </div>
    <div className={styles.breakdown}>
      <div>
        <h3>Elevation · sampled positions</h3>
        {bands.map(b => <div key={b.label} className={styles.barRow}>
          <span>{b.label}</span>
          <i style={{ width: (100 * b.count / maxBand) + '%' }} />
          <span>{b.count.toLocaleString()}</span>
        </div>)}
      </div>
      <div>
        <h3>Direction · median signal</h3>
        {sectors.map(s => <div key={s.label} className={styles.sector}>
          <b>{s.label}</b>
          <span style={{background: signalColor(s.median, limits)}} />
          <span>{s.median == null ? '—' : s.median.toFixed(1) + ' dBFS'}</span>
          <span>{s.signals.length.toLocaleString()} readings</span>
        </div>)}
      </div>
    </div>
    <p>Both summaries cover 0–90°. Live filters apply only to aircraft and trails.
      {data.sampled && ' Samples are balanced across recorded hours.'} Traffic mix and distance affect signal comparisons.</p>
  </section>
})
