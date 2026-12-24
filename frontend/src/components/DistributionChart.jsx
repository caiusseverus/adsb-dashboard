import { useHistoryData } from './useHistoryData'
import { RequestState } from './RequestState'
import Heatmap from './Heatmap'
import styles from './DistributionChart.module.css'
import { useOnceVisible } from '../hooks/useOnceVisible'
import { useUrlState } from '../hooks/useUrlState'
import { ceiling } from '../utils/heatScale'

const HOURS = [6, 12, 24, 48]
const feet = v => v.toLocaleString('en-GB') + ' ft'
const KINDS = {
  altitude: { title: 'Altitude over time', path: 'alt_heatmap', band: 500, tick: 10000, label: feet,
    top: data => ceiling(data.max_alt_observed, 5000, 10000) },
  range: { title: 'Range over time', path: 'range_heatmap', band: 5, tick: 50, label: v => v + ' nm',
    top: data => ceiling(data.max_range_observed, 25, 50) },
}

export default function DistributionChart({ kind }) {
  const { title, path, top, ...axis } = KINDS[kind]
  const [section, visible] = useOnceVisible()
  const [hours, setHours] = useUrlState(kind, 24, HOURS)
  const chart = useHistoryData(visible ? `/api/history/${path}?hours=${hours}` : null, true)
  const { data } = chart
  return <section className={styles.section} ref={section}>
    <div className={styles.titleRow}>
      <h2>{title}</h2><span>UTC</span>
      <div className={styles.controls}>
        {HOURS.map(h => <button key={h} aria-pressed={hours === h} onClick={() => setHours(h)}>{h}h</button>)}
      </div>
    </div>
    {visible && <RequestState resource={chart} name="the chart" />}
    {data && (data.cells.length
      ? <Heatmap name={title} data={data} hours={hours} top={top(data)} {...axis} />
      : <p>No data for this period.</p>)}
  </section>
}
