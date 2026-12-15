import { memo, useEffect, useState } from 'react'
import {
  ComposedChart, Area, Line, XAxis, YAxis, Tooltip, CartesianGrid, ReferenceDot, ResponsiveContainer,
} from 'recharts'
import { buildWindow, formatMinute, signed, summarize } from '../utils/liveAnalytics'
import styles from './MessageRateChart.module.css'

const periods = [[15, '15 min'], [60, '1 h'], [360, '6 h'], [1440, '24 h']]
const series = {
  mean: ['Mean msg/s', '#67b1ff'],
  band: ['Min–max msg/s', '#88bff7'],
  ac: ['Aircraft', '#56d785'],
  military: ['Military', '#cd9bff'],
  yesterday: ['Yesterday msg/s', '#f5ba61'],
}

function CustomTooltip({ active, payload, label }) {
  if (!active || !payload?.length) return null
  return (
    <div className={styles.tooltip}>
      <b>{new Date(label * 60000).toISOString().slice(0, 16).replace('T', ' ')} UTC</b>
      {payload.map(({ dataKey, value }) => (
        <div key={dataKey} style={{ color: series[dataKey][1] }}>
          {series[dataKey][0]} {Array.isArray(value) ? value.join('–') : value}
        </div>
      ))}
    </div>
  )
}

function comparison(current, previous, unit) {
  return `${current.toFixed(1)} vs ${previous.toFixed(1)} ${unit} (${signed(current - previous)})`
}

function MessageRateChart({ data }) {
  const [minutes, setMinutes] = useState(60)
  const [enabled, setEnabled] = useState(['mean', 'band', 'ac'])
  const [result, setResult] = useState(null)
  const [retry, setRetry] = useState(0)
  const end = data.at(-1)?.minute || Math.floor(Date.now() / 60000)
  const url = `/api/history/live-rates?minutes=${minutes}&end_minute=${end}`

  useEffect(() => {
    const ctrl = new AbortController()
    fetch(url, { signal: ctrl.signal })
      .then(response => {
        if (!response.ok) throw new Error()
        return response.json()
      })
      .then(rows => {
        if (!Array.isArray(rows)) throw new Error()
        if (!ctrl.signal.aborted) setResult({ url, rows })
      })
      .catch(() => {
        if (!ctrl.signal.aborted) setResult({ url, error: true })
      })
    return () => ctrl.abort()
  }, [url, retry])

  const loading = result?.url !== url
  const rows = buildWindow(loading ? [] : result.rows ?? [], data, end, minutes)
  const stats = summarize(rows)
  const showAircraft = enabled.includes('ac') || enabled.includes('military')
  const showRate = enabled.some(key => !['ac', 'military'].includes(key))
  // A line with missing neighbours has no segment to draw.
  const isolated = enabled.filter(key => key !== 'band').flatMap(key =>
    rows.filter((row, i) => row[key] != null && rows[i - 1]?.[key] == null && rows[i + 1]?.[key] == null)
      .map(row => ({ key, row })))
  const hasSamples = rows.some(row => enabled.some(key => row[key] != null))

  return (
    <div className={styles.container}>
      <div className={styles.controls} role="group" aria-label="Chart interval">
        {periods.map(([length, label]) => (
          <button key={length} aria-pressed={length === minutes} onClick={() => setMinutes(length)}>{label}</button>
        ))}
        <span>All feeds · Completed minutes · UTC</span>
      </div>
      <div className={styles.summary}>
        <span>Average <b>{stats.mean?.toFixed(1) ?? '—'} msg/s</b></span>
        <span>Peak <b>{stats.peak ?? '—'} msg/s</b></span>
        <span>Recorded <b>{stats.count}/{minutes} min</b></span>
        {stats.last != null && <span>Latest minute <b>{formatMinute(stats.last)} UTC</b></span>}
      </div>
      <div className={styles.controls} role="group" aria-label="Chart series">
        {Object.entries(series).map(([key, [label, color]]) => {
          const on = enabled.includes(key)
          return (
            <button key={key} aria-pressed={on} disabled={on && enabled.length === 1}
              style={{ color: on ? color : undefined }}
              onClick={() => setEnabled(on ? enabled.filter(k => k !== key) : [...enabled, key])}>
              <span aria-hidden="true">{key === 'band' ? '▰' : key === 'ac' || key === 'yesterday' ? '┄' : '━'}</span> {label}
            </button>
          )
        })}
      </div>
      {hasSamples ? (
        <>
          <div className={styles.axes}><span>{showRate && 'Messages / second'}</span><span>{showAircraft && 'Aircraft'}</span></div>
          <ResponsiveContainer width="100%" height={210}>
            <ComposedChart data={rows} margin={{ left: 0, right: 0, top: 8, bottom: 0 }}>
              <CartesianGrid strokeDasharray="3 3" stroke="#303b48" vertical={false} />
              <XAxis dataKey="minute" tickFormatter={formatMinute} tick={{ fill: '#b1bccb', fontSize: 11 }}
                minTickGap={18} interval="preserveStartEnd" />
              <YAxis yAxisId="rate" hide={!showRate} width={46} tick={{ fill: '#85bcff', fontSize: 11 }} />
              <YAxis yAxisId="ac" hide={!showAircraft} orientation="right" width={33}
                tick={{ fill: '#79d69c', fontSize: 11 }} allowDecimals={false} />
              <Tooltip content={<CustomTooltip />} />
              {enabled.includes('band') && (
                <Area yAxisId="rate" dataKey="band" stroke="none" fill="#479aff" fillOpacity={0.25}
                  activeDot={false} isAnimationActive={false} />
              )}
              {enabled.filter(key => key !== 'band').map(key => (
                <Line key={key} dataKey={key} yAxisId={key === 'ac' || key === 'military' ? 'ac' : 'rate'}
                  stroke={series[key][1]} strokeWidth={1.8} strokeDasharray={key === 'yesterday' ? '6 4' : key === 'ac' ? '4 2' : undefined}
                  dot={false} activeDot={{ r: 3 }} isAnimationActive={false} />
              ))}
              {isolated.map(({ key, row }) => (
                <ReferenceDot key={key + row.minute} x={row.minute} y={row[key]} r={2.5}
                  yAxisId={key === 'ac' || key === 'military' ? 'ac' : 'rate'} fill={series[key][1]} stroke="none" />
              ))}
            </ComposedChart>
          </ResponsiveContainer>
        </>
      ) : !loading && <p>No samples for the selected series.</p>}
      {loading ? <p role="status">Loading recorded minutes…</p> : result.error ? (
        <p role="status">History unavailable. Showing available live samples. <button onClick={() => {
          setResult(null)
          setRetry(n => n + 1)
        }}>Retry</button></p>
      ) : stats.paired ? (
        <div className={styles.summary}>
          <b>Compared with yesterday · {stats.paired} matched UTC minutes</b>
          <span>{comparison(stats.rate, stats.priorRate, 'msg/s')}</span>
          <span>{comparison(stats.aircraft, stats.priorAircraft, 'aircraft')}</span>
        </div>
      ) : <p>No matching minutes from yesterday.</p>}
      {!loading && stats.count < minutes && <p>{minutes - stats.count} missing minutes. Gaps are excluded from averages.</p>}
    </div>
  )
}

// The in-progress bucket changes every frame. Only completed minutes are plotted.
export default memo(MessageRateChart, (a, b) => a.data.at(-1)?.minute === b.data.at(-1)?.minute)
