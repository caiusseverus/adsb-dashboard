import { qualitySlots } from '../utils/radarPosition'
import { QUALITY_SERIES } from './RadarFitQuality'
import RadarPositionExplorer from './RadarPositionExplorer'
import { useMemo, useState } from 'react'
import { Area, CartesianGrid, ComposedChart, Line, ReferenceLine, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts'
import { fmtDateTime } from '../utils/format'
import { useResource } from '../utils/useResource'
import { RequestState } from './RequestState'
import styles from './RadarPositionComparison.module.css'
import { useUrlState } from '../hooks/useUrlState'

const API_BASE = import.meta.env.PROD ? '' : 'http://localhost:8000'

const GRID = '#27313b'
const AXIS = { stroke: '#9baab9', fontSize: 11 }
const TOOLTIP = { backgroundColor: '#101820', borderColor: '#394551', fontSize: 12 }

function timeAxis(points) {
  const first = points[0].ts
  const last = points.at(-1).ts
  const tick = new Intl.DateTimeFormat('en-GB', {
    timeZone: 'UTC',
    ...(last - first >= 86400 && { month: 'short', day: 'numeric' }),
    ...(last - first < 7 * 86400 && { hour: '2-digit', minute: '2-digit', hourCycle: 'h23' }),
    ...(last - first < 300 && { second: '2-digit' }),
  })
  return {
    dataKey: 'ts', type: 'number', domain: first === last ? [first - 60, last + 60] : [first, last], allowDataOverflow: true,
    tickFormatter: ts => tick.format(ts * 1000), minTickGap: 30, ...AXIS,
  }
}

const score = value => Array.isArray(value) ? value.map(Math.round).join(' to ') : Math.round(value)

// One measure at a time, steadied: the fits' own values jump about too much to follow.
function QualityPlot({ points }) {
  const [measure, setMeasure] = useState('score')
  const rows = useMemo(() => qualitySlots(points, measure), [points, measure])
  const [, name, color] = QUALITY_SERIES.find(([key]) => key === measure)
  const latest = points.at(-1).quality
  return (
    <>
      <div className={styles.legend} role="group" aria-label="Quality measure">
        {QUALITY_SERIES.map(([key, label]) => (
          <button key={key} type="button" aria-pressed={key === measure} onClick={() => setMeasure(key)}>
            {label} <b>{Number.isFinite(latest?.[key]) ? Math.round(latest[key]) : '—'}</b>
          </button>
        ))}
      </div>
      <ResponsiveContainer width="100%" height={200}>
        <ComposedChart data={rows} margin={{ top: 10, right: 40, bottom: 2, left: 0 }} accessibilityLayer>
          <CartesianGrid stroke={GRID} vertical={false} />
          <XAxis {...timeAxis(points)} />
          <YAxis width={62} domain={[0, 100]} ticks={[0, 25, 50, 75, 100]} {...AXIS} />
          <ReferenceLine y={50} stroke="#8b949e" strokeDasharray="4 4" />
          <Tooltip formatter={score} labelFormatter={ts => fmtDateTime(ts)} contentStyle={TOOLTIP} isAnimationActive={false} />
          <Area dataKey="band" name="Middle half of fits" stroke="none" fill={color} fillOpacity={0.2} activeDot={false} isAnimationActive={false} />
          <Line dataKey="middle" name={`${name}, median`} stroke={color} strokeWidth={2.2} dot={rows.length < 12 && { r: 2.5, fill: color, strokeWidth: 0 }}
            activeDot={{ r: 4 }} isAnimationActive={false} />
        </ComposedChart>
      </ResponsiveContainer>
      <p>Line: median fit. Shaded: middle half of the fits. Dashed: 50, typical for this radar. Not a measure of accuracy.</p>
    </>
  )
}

export default function RadarPositionComparison({ radarId, detail }) {
  const [hours, setHours] = useUrlState('compared', 168, [24, 168, 720, 0])
  const url = `${API_BASE}/api/radar/tracks/${radarId}/comparison?hours=${hours}`
  // Every distance is measured from the pin, so one that moved makes the old answer wrong.
  const history = useResource(url, {
    key: [url, detail.pin?.lat, detail.pin?.lon].join('|'), refresh: detail.fits, pollMs: 60_000, timeoutMs: 20_000,
  })
  const { data } = history
  const latest = data?.points.at(-1)
  const hasScores = data?.points.some(p => Number.isFinite(p.quality?.score))
  return (
    <section className={styles.panel} aria-label="Position history">
      <header>
        <strong>Position history</strong>
        <select aria-label="Period" value={hours} onChange={event => setHours(Number(event.target.value))}>
          <option value={24}>24h</option>
          <option value={168}>7d</option>
          <option value={720}>30d</option>
          <option value={0}>All</option>
        </select>
      </header>
      <RequestState resource={history} name="the position history" />
      {!data ? null
          : !latest ? <p>No fits in this period.</p>
            : <>
              <RadarPositionExplorer key={hours} data={data} detail={detail} />
              <h3 className={styles.scores}>Quality, 0–100</h3>
              {hasScores ? <QualityPlot points={data.points} />
                : <p>{latest.quality?.status === 'warming' ? 'Needs 3 hours of data.' : 'No data for this period.'}</p>}
              <p>Latest {fmtDateTime(latest.ts)} · {latest.n.toLocaleString()} fits{data.sampled && ' · Sampled'}</p>
            </>}
    </section>
  )
}
