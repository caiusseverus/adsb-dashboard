import { GOOD, MILITARY, MLAT, TEXT_SOFT } from '../utils/theme'
import { useHistoryData } from './useHistoryData'
import { RequestState } from './RequestState'
import { useId } from 'react'
import {
  ComposedChart,
  Area,
  Line,
  XAxis,
  YAxis,
  Tooltip,
  CartesianGrid,
  ResponsiveContainer,
} from 'recharts'
import styles from './TrendChart.module.css'
import { useUrlState } from '../hooks/useUrlState'

const DAY_OPTIONS = [30, 90, 180, 365]
const SERIES = [
  { key: 'total', name: 'Total', colour: TEXT_SOFT },
  { key: 'civil', name: 'Civil', colour: GOOD },
  { key: 'military', name: 'Military', colour: MILITARY },
  { key: 'mlat', name: 'MLAT', colour: MLAT },
]

function formatDate(dateStr) {
  const d = new Date(dateStr + 'T00:00:00Z')
  return d.toLocaleDateString(undefined, { month: 'short', day: 'numeric', timeZone: 'UTC' })
}

const CustomTooltip = ({ active, payload, label }) => {
  if (!active || !payload?.length) return null
  const { row, today } = payload[0].payload
  if (!row) return null
  return (
    <div style={{
      background: '#161b22', border: '1px solid #30363d',
      borderRadius: 6, padding: '0.4rem 0.75rem', fontSize: 12, color: '#c9d1d9',
    }}>
      <div style={{ color: 'var(--text-muted)', marginBottom: 4 }}>{label}{today && ', so far'}</div>
      {SERIES.filter(({ key }) => key !== 'mlat' || row.mlat > 0).map(({ key, name, colour }) =>
        <div key={key}><span style={{ color: colour }}>●</span> {name} {row[key]?.toLocaleString() ?? '—'}</div>)}
    </div>
  )
}

export default function TrendChart() {
  const uid = useId()
  const gradId = `totalGrad-${uid}`
  const [days, setDays] = useUrlState('trend', 90, DAY_OPTIONS)
  const chart = useHistoryData(`/api/history/trend?days=${days}`, false, days)
  const { data: rows = [], today, view: shown } = chart
  // Leave gaps where the receiver supplied no daily record.
  const byDate = new Map(rows.map(row => [row.date, row]))
  // Today is not over: its line is dashed, from yesterday's figure to today's so far.
  const data = rows.length ? Array.from({ length: shown }, (_, i) => {
    const left = shown - 1 - i
    const date = new Date(today - left * 86400000).toISOString().slice(0, 10)
    const row = byDate.get(date)
    const point = { row, time: formatDate(date), today: !left }
    for (const { key } of row ? SERIES : []) {
      if (left) point[key] = row[key]
      if (left < 2) point[key + 'Today'] = row[key]
    }
    return point
  }) : []
  const series = SERIES.filter(({ key }) => key !== 'mlat' || rows.some(row => row.mlat > 0))

  return (
    <div className={styles.container}>
      <div className={styles.header}>
        <h2 className={styles.heading}>Aircraft per day</h2>
        <div className={styles.controls}>
          {DAY_OPTIONS.map(d => (
            <button
              key={d}
              aria-pressed={days === d}
              onClick={() => setDays(d)}
            >{d}d</button>
          ))}
        </div>
      </div>

      {!chart.old && <RequestState resource={chart} name="the chart" />}
      {!chart.data ? null : data.length === 0 ? (
        <div className={styles.empty}>No data for this period.</div>
      ) : (
        <div className={chart.old ? styles.old : undefined} aria-busy={chart.old}>
        <div className={styles.legend}>
          {series.map(({ key, name, colour }) =>
            <span key={key} className={styles.legendItem}><span className={styles.dot} style={{ background: colour }} /> {name}</span>)}
          <span className={styles.legendItem}>Dashed: today so far</span>
        </div>
        <ResponsiveContainer width="100%" height={180}>
          <ComposedChart data={data} margin={{ top: 4, right: 8, bottom: 0, left: 0 }}>
            <defs>
              <linearGradient id={gradId} x1="0" y1="0" x2="0" y2="1">
                <stop offset="5%"  stopColor={TEXT_SOFT} stopOpacity={0.15} />
                <stop offset="95%" stopColor={TEXT_SOFT} stopOpacity={0} />
              </linearGradient>
            </defs>
            <CartesianGrid strokeDasharray="3 3" stroke="#21262d" vertical={false} />
            <XAxis
              dataKey="time"
              tick={{ fill: 'var(--text-muted)', fontSize: 11 }}
              tickLine={false}
              axisLine={{ stroke: '#21262d' }}
              interval="preserveStartEnd"
            />
            <YAxis
              tick={{ fill: 'var(--text-muted)', fontSize: 11 }}
              tickLine={false}
              axisLine={false}
              width={36}
            />
            <Tooltip content={<CustomTooltip />} />
            <Area
              type="monotone"
              dataKey="total"
              stroke="none"
              fill={`url(#${gradId})`}
              dot={false}
              isAnimationActive={false}
            />
            {series.flatMap(({ key, colour }) => [key, key + 'Today'].map(dataKey =>
              <Line
                key={dataKey}
                type="monotone"
                dataKey={dataKey}
                stroke={colour}
                strokeWidth={1.5}
                strokeDasharray={dataKey === key ? undefined : '3 3'}
                dot={false}
                isAnimationActive={false}
              />
            ))}
          </ComposedChart>
        </ResponsiveContainer>
        </div>
      )}
    </div>
  )
}
