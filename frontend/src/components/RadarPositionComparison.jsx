import { SERIES, qualitySlots } from '../utils/radarPosition'
import { QUALITY_SERIES } from './RadarFitQuality'
import RadarPositionExplorer from './RadarPositionExplorer'
import { useMemo, useState } from 'react'
import { Area, CartesianGrid, ComposedChart, Line, LineChart, ReferenceLine, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts'
import { fmtDateTime } from '../utils/format'
import { useResource } from '../utils/useResource'
import { RequestState } from './RequestState'
import styles from './RadarPositionComparison.module.css'
import { useUrlState } from '../hooks/useUrlState'

const API_BASE = import.meta.env.PROD ? '' : 'http://localhost:8000'
const distance = value => Number.isFinite(value) ? Math.round(value).toLocaleString() + ' m' : '—'

const GRID = '#27313b'
const AXIS = { stroke: '#9baab9', fontSize: 11 }
const TOOLTIP = { backgroundColor: '#101820', borderColor: '#394551', fontSize: 12 }

// The time axis both charts share, so that they line up.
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

function ComparisonPlot({ points, visible, sampled }) {
  // Match the gap rule on the fitted place trail. Keep isolated samples visible.
  const rows = useMemo(() => points.flatMap((point, index) => {
    const previous = points[index - 1]
    return previous && !sampled && (point.new_segment || point.ts - previous.ts > 7200)
      ? [{ ts: (point.ts + previous.ts) / 2 }, point] : [point]
  }), [points, sampled])
  return (
    <ResponsiveContainer width="100%" height={225}>
      <LineChart data={rows} margin={{ top: 10, right: 40, bottom: 2, left: 0 }} accessibilityLayer>
        <CartesianGrid stroke={GRID} vertical={false} />
        <XAxis {...timeAxis(points)} />
        <YAxis width={62} tickFormatter={distance} {...AXIS} />
        <Tooltip formatter={distance} labelFormatter={ts => fmtDateTime(ts)} contentStyle={TOOLTIP} isAnimationActive={false} />
        {SERIES.map(([key, name, color]) => visible.includes(key) && (
          <Line key={key} dataKey={key} name={name} stroke={color} strokeWidth={2.2}
            dot={!sampled && { r: points.length < 60 ? 2.5 : 1, fill: color, strokeWidth: 0 }}
            activeDot={{ r: 4 }} isAnimationActive={false} />
        ))}
      </LineChart>
    </ResponsiveContainer>
  )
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
          <button key={key} type="button" aria-pressed={key === measure} data-choice onClick={() => setMeasure(key)}>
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
  const [visible, setVisible] = useState(SERIES.map(([key]) => key))
  const url = `${API_BASE}/api/radar/tracks/${radarId}/comparison?hours=${hours}`
  // Every distance is measured from the pin, so one that moved makes the old answer wrong.
  const comparison = useResource(url, {
    key: [url, detail.pin?.lat, detail.pin?.lon].join('|'), refresh: detail.fits, pollMs: 60_000, timeoutMs: 20_000,
  })
  const { data } = comparison
  const latest = data?.points.at(-1)
  const hasScores = data?.points.some(p => Number.isFinite(p.quality?.score))
  return (
    <section className={styles.panel} aria-label="Position methods">
      <header>
        <strong>Position methods</strong>
        <select aria-label="Comparison period" value={hours} onChange={event => setHours(Number(event.target.value))}>
          <option value={24}>24h</option>
          <option value={168}>7d</option>
          <option value={720}>30d</option>
          <option value={0}>All</option>
        </select>
      </header>
      <RequestState resource={comparison} name="the comparison" />
      {!data ? null
          : !latest ? <p>No fits in this period.</p>
            : <>
              <RadarPositionExplorer key={hours} data={data} detail={detail} />
              <h3 className={styles.scores}>{data.pinned ? 'Distance to the pin' : 'No pin: distance from Rolling 20'}</h3>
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
              <h3 className={styles.scores}>Quality, 0–100</h3>
              {hasScores ? <QualityPlot points={data.points} />
                : <p>{latest.quality?.status === 'warming' ? 'Needs 3 hours of data.' : 'No data for this period.'}</p>}
              <p>Latest {fmtDateTime(latest.ts)} · {latest.n.toLocaleString()} fits{data.sampled && ' · Sampled'}</p>
            </>}
    </section>
  )
}
