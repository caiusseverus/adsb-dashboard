import { SERIES } from '../utils/radarPosition'
import RadarPositionExplorer from './RadarPositionExplorer'
import { useEffect, useMemo, useState } from 'react'
import { CartesianGrid, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts'
import styles from './RadarPositionComparison.module.css'

const API_BASE = import.meta.env.PROD ? '' : 'http://localhost:8000'
const distance = value => Number.isFinite(value) ? Math.round(value).toLocaleString() + ' m' : '—'

function useComparison(radarId, hours, pin, fits) {
  const [state, setState] = useState({})
  const key = [radarId, hours, pin?.lat, pin?.lon].join('/')
  useEffect(() => {
    const controller = new AbortController()
    let timer
    async function load() {
      try {
        const response = await fetch(`${API_BASE}/api/radar/tracks/${radarId}/comparison?hours=${hours}`, {
          signal: AbortSignal.any([controller.signal, AbortSignal.timeout(20000)]),
        })
        if (!response.ok) throw new Error()
        const data = await response.json()
        if (!controller.signal.aborted) setState({ key, data })
      } catch {
        if (!controller.signal.aborted) setState({ key, failed: true })
      }
      if (!controller.signal.aborted) timer = setTimeout(load, 60000)
    }
    load()
    return () => {
      controller.abort()
      clearTimeout(timer)
    }
  }, [key, radarId, hours, fits])
  return state.key === key ? state : {}
}

function ComparisonPlot({ points, visible, sampled }) {
  // Match the gap rule on the rolling place trail. Keep isolated samples visible.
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
    <ResponsiveContainer width="100%" height={225}>
      <LineChart data={rows} margin={{ top: 10, right: 40, bottom: 2, left: 0 }} accessibilityLayer>
        <CartesianGrid stroke="#27313b" vertical={false} />
        <XAxis dataKey="ts" type="number" domain={first === last ? [first - 60, last + 60] : [first, last]}
          tickFormatter={ts => tick.format(ts * 1000)} minTickGap={30} stroke="#9baab9" fontSize={11} />
        <YAxis width={62} tickFormatter={distance} stroke="#9baab9" fontSize={11} />
        <Tooltip formatter={distance} labelFormatter={ts => new Date(ts * 1000).toLocaleString()}
          contentStyle={{ backgroundColor: '#101820', borderColor: '#394551', fontSize: 12 }}
          isAnimationActive={false} />
        {SERIES.map(([key, name, color]) => visible.includes(key) && (
          <Line key={key} dataKey={key} name={name} stroke={color} strokeWidth={2}
            dot={!sampled && { r: points.length < 60 ? 2.5 : 1, fill: color, strokeWidth: 0 }}
            activeDot={{ r: 4 }} isAnimationActive={false} />
        ))}
      </LineChart>
    </ResponsiveContainer>
  )
}

export default function RadarPositionComparison({ radarId, detail }) {
  const [hours, setHours] = useState(168)
  const [visible, setVisible] = useState(SERIES.map(([key]) => key))
  const { data, failed } = useComparison(radarId, hours, detail.pin, detail.fits)
  const latest = data?.points.at(-1)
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
      {failed ? <p role="status">Comparison unavailable. Retrying in one minute.</p>
        : !data ? <p role="status">Loading comparison…</p>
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
              <ComparisonPlot points={data.points} visible={visible} sampled={data.sampled} />
              <p>Latest shown {new Date(latest.ts * 1000).toLocaleString()} · {latest.n.toLocaleString()} fits
                {latest.n < 100 && ' · Rolling 100 is warming up'}
                {data.sampled && " · Sampled history · Gaps may be hidden"}
                · History starts with recorded fits for the current fit model.</p>
              <p>Hourly geometric medians give each hour with fits one vote, including the current partial hour.
                Hours start at the first recorded fit for this model.</p>
              <p>Experimental Kalman estimates noise from successive fits. Per-fit covariance is unavailable.</p>
            </>}
    </section>
  )
}
