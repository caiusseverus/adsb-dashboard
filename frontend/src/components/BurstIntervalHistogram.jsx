import { useMemo, useState } from 'react'
import {
  CartesianGrid, Line, LineChart, ReferenceLine, ResponsiveContainer, Tooltip, XAxis, YAxis,
} from 'recharts'
import { buildBurstIntervalHistogram } from '../utils/burstIntervalHistogram'
import { radarTurnUs } from '../utils/radarList'
import styles from './BurstIntervalHistogram.module.css'

function IntervalTooltip({ active, payload, binWidthMs, maxSeconds }) {
  const bin = payload?.[0]?.payload
  if (!active || !bin || bin.intervalS >= maxSeconds) return null
  const end = Math.min(maxSeconds, bin.intervalS + binWidthMs / 1000)
  return (
    <div className={styles.tooltip}>
      <strong>{bin.intervalS.toFixed(3)}–{end.toFixed(3)} s</strong>
      <span>{bin.count.toLocaleString()} samples</span>
    </div>
  )
}

export default function BurstIntervalHistogram({ timeline, loading, radars = [] }) {
  const [binWidthMs, setBinWidthMs] = useState(50)
  const [maxSeconds, setMaxSeconds] = useState(20)
  const { bins, samples, outside, maxCount } = useMemo(
    () => buildBurstIntervalHistogram(timeline?.icaos ?? [], binWidthMs, maxSeconds),
    [timeline, binWidthMs, maxSeconds],
  )
  // Every radar found on the code marks its turn, so each peak can be checked against a radar;
  // without any, the timeline's own dominant and secondary estimates are shown instead.
  const markers = (radars.length > 0
    ? radars.map(radar => ({ label: radar.label, period: radarTurnUs(radar) / 1e6, color: radar.colour }))
    : [
        { label: 'Estimated dominant period', period: timeline?.dominant_period_s, color: '#f2cc60' },
        { label: 'Secondary candidate', period: timeline?.secondary_period_s, color: '#d2a8ff' },
      ]
  ).filter(({ period }) => Number.isFinite(period) && period > 0 && period < maxSeconds)
  const ticks = Array.from({ length: 6 }, (_, index) => index * maxSeconds / 5)

  return (
    <div className={styles.panel}>
      <div className={styles.controls}>
        <label>
          Bin width
          <select value={binWidthMs} onChange={event => setBinWidthMs(Number(event.target.value))}>
            {[25, 50, 100].map(width => <option key={width} value={width}>{width} ms</option>)}
          </select>
        </label>
        <label>
          Interval range
          <select value={maxSeconds} onChange={event => setMaxSeconds(Number(event.target.value))}>
            {[10, 20, 40, 60].map(limit => <option key={limit} value={limit}>0–{limit} s</option>)}
          </select>
        </label>
        {timeline && (
          <span className={styles.count}>
            {samples.toLocaleString()} samples in {timeline.window_s ?? 300} s
            {outside > 0 && ` · ${outside.toLocaleString()} above range`}
          </span>
        )}
      </div>
      {samples === 0 ? (
        <div role="status" className={styles.empty}>
          {loading ? 'Loading burst intervals…' : 'No consecutive burst intervals in this range.'}
        </div>
      ) : (
        <>
          <div className={styles.plot} role="img" aria-label="Histogram of consecutive same-aircraft burst intervals. Horizontal axis in seconds, vertical axis in samples.">
            <ResponsiveContainer width="100%" height="100%">
              <LineChart data={bins} margin={{ top: 12, right: 18, bottom: 24, left: 10 }}>
                <CartesianGrid stroke="#263242" strokeDasharray="3 5" />
                <XAxis
                  dataKey="intervalS" type="number" domain={[0, maxSeconds]} ticks={ticks} stroke="#8b949e"
                  label={{ value: 'Burst interval (s)', position: 'insideBottom', offset: -12, fill: '#c9d1d9' }}
                />
                <YAxis
                  domain={[0, maxCount]} allowDecimals={false} stroke="#8b949e"
                  label={{ value: 'Samples', angle: -90, position: 'insideLeft', fill: '#c9d1d9' }}
                />
                <Tooltip content={<IntervalTooltip binWidthMs={binWidthMs} maxSeconds={maxSeconds} />} />
                {markers.map(marker => (
                  <ReferenceLine key={marker.label} x={marker.period} stroke={marker.color} strokeDasharray="4 4" />
                ))}
                <Line type="stepAfter" dataKey="count" stroke="#58a6ff" strokeWidth={2} dot={false} isAnimationActive={false} />
              </LineChart>
            </ResponsiveContainer>
          </div>
          {markers.length > 0 && (
            <div className={styles.markers}>
              {markers.map(marker => (
                <span key={marker.label} style={{ borderColor: marker.color }}>
                  {marker.label} {marker.period.toFixed(3)} s
                </span>
              ))}
            </div>
          )}
        </>
      )}
      <p className={styles.note}>Intervals are pooled across all aircraft. Missed sweeps can produce peaks at multiples of a period.</p>
    </div>
  )
}
