import { SERIES } from '../utils/radarPosition'
import { QUALITY_SERIES } from './RadarFitQuality'
import RadarPositionExplorer from './RadarPositionExplorer'
import { useId, useMemo, useState } from 'react'
import { CartesianGrid, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts'
import { useResource } from '../utils/useResource'
import { RequestState } from './RequestState'
import styles from './RadarPositionComparison.module.css'
import { useUrlState } from '../hooks/useUrlState'

const API_BASE = import.meta.env.PROD ? '' : 'http://localhost:8000'
const distance = value => Number.isFinite(value) ? Math.round(value).toLocaleString() + ' m' : '—'

function ComparisonPlot({ points, visible, sampled, syncId, quality = false }) {
  const series = quality ? QUALITY_SERIES : SERIES
  const format = quality ? Math.round : distance
  // Match the gap rule on the fitted place trail. Keep isolated samples visible.
  const rows = useMemo(() => points.flatMap((point, index) => {
    const previous = points[index - 1]
    return previous && !sampled && (point.new_segment || point.ts - previous.ts > 7200)
      ? [{ ts: (point.ts + previous.ts) / 2 }, point] : [point]
  }), [points, sampled])
  const first = points[0].ts
  const last = points.at(-1).ts
  const tick = new Intl.DateTimeFormat(undefined, {
    ...(last - first >= 86400 && { month: 'short', day: 'numeric' }),
    ...(last - first < 7 * 86400 && { hour: '2-digit', minute: '2-digit', hourCycle: 'h23' }),
    ...(last - first < 300 && { second: '2-digit' }),
  })
  return (
    <ResponsiveContainer width="100%" height={quality ? 160 : 225}>
      <LineChart syncId={syncId} data={rows} margin={{ top: 10, right: 40, bottom: 2, left: 0 }} accessibilityLayer>
        <CartesianGrid stroke="#27313b" vertical={false} />
        <XAxis dataKey="ts" type="number" domain={first === last ? [first - 60, last + 60] : [first, last]}
          tickFormatter={ts => tick.format(ts * 1000)} minTickGap={30} stroke="#9baab9" fontSize={11} />
        <YAxis width={62} tickFormatter={format} domain={quality ? [0, 100] : undefined}
          ticks={quality ? [0, 25, 50, 75, 100] : undefined} stroke="#9baab9" fontSize={11} />
        <Tooltip formatter={format} labelFormatter={ts => new Date(ts * 1000).toLocaleString()}
          contentStyle={{ backgroundColor: '#101820', borderColor: '#394551', fontSize: 12 }}
          isAnimationActive={false} />
        {series.map(([key, name, color]) => visible.includes(key) && (
          <Line key={key} dataKey={quality ? 'quality.' + key : key} name={name} stroke={color}
            strokeWidth={quality && key !== 'score' ? 1.4 : 2.2}
            dot={!sampled && { r: points.length < 60 ? 2.5 : 1, fill: color, strokeWidth: 0 }}
            activeDot={{ r: 4 }} isAnimationActive={false} />
        ))}
      </LineChart>
    </ResponsiveContainer>
  )
}

export default function RadarPositionComparison({ radarId, detail }) {
  const syncId = useId()
  const [hours, setHours] = useUrlState('compared', 168, [24, 168, 720, 0])
  const [visible, setVisible] = useState(SERIES.map(([key]) => key))
  const url = `${API_BASE}/api/radar/tracks/${radarId}/comparison?hours=${hours}`
  // Every distance is measured from the pin, so one that moved makes the old answer wrong.
  const comparison = useResource(url, {
    key: [url, detail.pin?.lat, detail.pin?.lon].join('|'), refresh: detail.fits, pollMs: 60_000, timeoutMs: 20_000,
  })
  const { data } = comparison
  const latest = data?.points.at(-1)
  const hasScores = data?.points.some(p => Number.isFinite(p.quality?.score))
  const [qualityVisible, setQualityVisible] = useState(QUALITY_SERIES.map(([key]) => key))
  return (
    <section className={styles.panel} aria-label="Long-term position comparison">
      <header>
        <strong>Long-term position comparison</strong>
        <select aria-label="Comparison period" value={hours} onChange={event => setHours(Number(event.target.value))}>
          <option value={24}>24 hours</option>
          <option value={168}>7 days</option>
          <option value={720}>30 days</option>
          <option value={0}>All history</option>
        </select>
      </header>
      <RequestState resource={comparison} name="the comparison" />
      {!data ? null
          : !latest ? <p>No comparison samples in this period.</p>
            : <>
              <RadarPositionExplorer key={hours} data={data} detail={detail} />
              <h3 className={styles.scores}>Long-term distances</h3>
              <p>{data.pinned
                ? 'Distance to the current pin. Moving the pin rescores the whole history. An uncertain pin can change the ranking.'
                : 'No pin. Distances show separation from rolling 20 at each update, not position error.'}</p>
              <div className={styles.legend}>
                {SERIES.map(([key, label, color]) => (
                  <button key={key} type="button" aria-pressed={visible.includes(key)}
                    disabled={visible.length === 1 && visible.includes(key)}
                    onClick={() => setVisible(old => old.includes(key) ? old.filter(k => k !== key) : [...old, key])}>
                    <span style={{ background: color }} />{label} <b>{distance(latest[key])}</b>
                  </button>
                ))}
              </div>
              <ComparisonPlot points={data.points} visible={visible} sampled={data.sampled} syncId={syncId} />
              <h3 className={styles.scores}>Local quality history · 0–100</h3>
              {hasScores ? <>
                <p>Higher scores indicate better conditions relative to this radar’s recent fits. These scores do not measure absolute accuracy.</p>
                <div className={styles.legend}>
                  {QUALITY_SERIES.map(([key, label, color]) => (
                    <button key={key} type="button" aria-pressed={qualityVisible.includes(key)}
                      disabled={qualityVisible.length === 1 && qualityVisible.includes(key)}
                      onClick={() => setQualityVisible(old => old.includes(key) ? old.filter(k => k !== key) : [...old, key])}>
                      <span style={{ background: color }} />{label} <b>{Number.isFinite(latest.quality?.[key]) ? Math.round(latest.quality[key]) : '—'}</b>
                    </button>
                  ))}
                </div>
                <ComparisonPlot points={data.points} visible={qualityVisible} sampled={data.sampled} syncId={syncId} quality />
              </> : <p>{latest.quality?.status === 'warming' ? 'Waiting for six completed half-hours of fit evidence.' : 'No quality scores in this period.'}</p>}
              <p>Latest shown {new Date(latest.ts * 1000).toLocaleString()} · {latest.n.toLocaleString()} fits
                {latest.n < 100 && ' · Rolling 100 is warming up'}
                {data.sampled && " · Sampled history · Gaps may be hidden"}
                · History starts with recorded fits for the current fit model.</p>
              <p>The information-weighted centre uses every fit, counting each for more in the directions its aircraft timing resolves well
                and for less when it falls far from the rest. It is the fitted place shown elsewhere.</p>
              <p>Hourly geometric medians give each hour with fits one vote, including the current partial hour.
                Hours start at the first recorded fit for this model.</p>
              <p>Quality Kalman slows updates in poor local conditions and limits recovery boosts. Both experimental Kalman methods estimate noise from successive fits.</p>
            </>}
    </section>
  )
}
