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

function formatDate(dateStr) {
  const d = new Date(dateStr + 'T00:00:00Z')
  return d.toLocaleDateString(undefined, { month: 'short', day: 'numeric', timeZone: 'UTC' })
}

const CustomTooltip = ({ active, payload, label }) => {
  if (!active || !payload?.length) return null
  const byKey = Object.fromEntries(payload.map(p => [p.dataKey, p.value]))
  return (
    <div style={{
      background: '#161b22', border: '1px solid #30363d',
      borderRadius: 6, padding: '0.4rem 0.75rem', fontSize: 12, color: '#c9d1d9',
    }}>
      <div style={{ color: 'var(--text-muted)', marginBottom: 4 }}>{label}</div>
      <div><span style={{ color: TEXT_SOFT }}>●</span> Total {byKey.total}</div>
      <div><span style={{ color: GOOD }}>●</span> Civil {byKey.civil}</div>
      <div><span style={{ color: MILITARY }}>●</span> Military {byKey.military}</div>
      {byKey.mlat > 0 && <div><span style={{ color: MLAT }}>●</span> MLAT {byKey.mlat}</div>}
    </div>
  )
}

export default function TrendChart() {
  const uid = useId()
  const gradId = `totalGrad-${uid}`
  const [days, setDays] = useUrlState('trend', 90, DAY_OPTIONS)
  const chart = useHistoryData(`/api/history/trend?days=${days}`)
  const { data: rows = [], today } = chart
  // Leave gaps where the receiver supplied no daily record.
  const byDate = new Map(rows.map(row => [row.date, row]))
  const data = rows.length ? Array.from({ length: days }, (_, i) => {
    const date = new Date(today - (days - 1 - i) * 86400000).toISOString().slice(0, 10)
    return { ...byDate.get(date), time: formatDate(date) }
  }) : []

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

      <RequestState resource={chart} name="the chart" />
      {!chart.data ? null : data.length === 0 ? (
        <div className={styles.empty}>No data for this period.</div>
      ) : (
        <>
        <div className={styles.legend}>
          <span className={styles.legendItem}><span className={styles.dot} style={{background:TEXT_SOFT}} /> Total</span>
          <span className={styles.legendItem}><span className={styles.dot} style={{background:GOOD}} /> Civil</span>
          <span className={styles.legendItem}><span className={styles.dot} style={{background:MILITARY}} /> Military</span>
          {data.some(d => d.mlat > 0) && <span className={styles.legendItem}><span className={styles.dot} style={{background:MLAT}} /> MLAT</span>}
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
            <Line
              type="monotone"
              dataKey="total"
              stroke={TEXT_SOFT}
              strokeWidth={1.5}
              dot={false}
              isAnimationActive={false}
            />
            <Line
              type="monotone"
              dataKey="civil"
              stroke={GOOD}
              strokeWidth={1.5}
              dot={false}
              isAnimationActive={false}
            />
            <Line
              type="monotone"
              dataKey="military"
              stroke={MILITARY}
              strokeWidth={1.5}
              dot={false}
              isAnimationActive={false}
            />
            {data.some(d => d.mlat > 0) && (
              <Line
                type="monotone"
                dataKey="mlat"
                stroke={MLAT}
                strokeWidth={1.5}
                strokeDasharray="4 2"
                dot={false}
                isAnimationActive={false}
              />
            )}
          </ComposedChart>
        </ResponsiveContainer>
        </>
      )}
    </div>
  )
}
