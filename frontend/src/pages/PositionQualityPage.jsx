import { useEffect, useMemo, useState } from 'react'
import {
  CartesianGrid,
  Legend,
  Line,
  LineChart,
  ReferenceLine,
  ResponsiveContainer,
  Scatter,
  ScatterChart,
  Tooltip,
  XAxis,
  YAxis,
} from 'recharts'
import { utcClock } from '../utils/events'
import { requestJson } from '../utils/serverError'
import styles from './PositionQualityPage.module.css'
import { LINE_STRONG, TOOLTIP } from '../utils/theme'

const API_BASE = import.meta.env.PROD ? '' : 'http://localhost:8000'

const fmt = (value, digits = 1) => {
  if (value === null || value === undefined || Number.isNaN(value)) return '—'
  return Number(value).toFixed(digits)
}

export default function PositionQualityPage() {
  const [rows, setRows] = useState([])
  const [updatedAt, setUpdatedAt] = useState(null)
  const [error, setError] = useState(null)
  const [selectedIcao, setSelectedIcao] = useState(null)
  const [detail, setDetail] = useState(null)

  useEffect(() => {
    let alive = true
    let id = null
    const pull = async () => {
      try {
        const json = await requestJson(`${API_BASE}/api/position-quality`)
        if (!alive) return
        setRows(json.aircraft ?? [])
        setUpdatedAt(json.updated_at ?? null)
        setError(json.error ? `Could not read readsb: ${json.error}` : null)
      } catch (e) {
        if (!alive) return
        setRows([])
        setError(`Could not load the comparison: ${e.message}`)
      }
    }
    const start = () => { pull(); id = setInterval(pull, 1000) }
    const stop  = () => clearInterval(id)
    const onVisibility = () => document.hidden ? stop() : start()
    document.addEventListener('visibilitychange', onVisibility)
    if (!document.hidden) start()
    return () => { alive = false; stop(); document.removeEventListener('visibilitychange', onVisibility) }
  }, [])

  useEffect(() => {
    if (!selectedIcao) return
    let alive = true
    let id = null
    const pull = async () => {
      try {
        const res = await fetch(`${API_BASE}/api/position-quality/${selectedIcao}`)
        if (!res.ok) return
        const json = await res.json()
        if (alive) setDetail(json)
      } catch {
        // ignored
      }
    }
    const start = () => { pull(); id = setInterval(pull, 1000) }
    const stop  = () => clearInterval(id)
    const onVisibility = () => document.hidden ? stop() : start()
    document.addEventListener('visibilitychange', onVisibility)
    if (!document.hidden) start()
    return () => { alive = false; stop(); document.removeEventListener('visibilitychange', onVisibility) }
  }, [selectedIcao])

  const chartData = useMemo(
    () =>
      (detail?.history ?? []).map((point) => ({
        t: utcClock(point.ts),
        internalAltitude: point.internal_altitude,
        readsbAltitude: point.readsb_altitude,
      })),
    [detail]
  )

  const offsetHistory = useMemo(() => {
    return (detail?.history ?? [])
      .map((point) => {
        const internalLat = point.internal_lat
        const internalLon = point.internal_lon
        const readsbLat = point.readsb_lat
        const readsbLon = point.readsb_lon
        if ([internalLat, internalLon, readsbLat, readsbLon].some((v) => v === null || v === undefined)) {
          return null
        }
        return {
          dx: (internalLon - readsbLon) * 111_320 * Math.cos((readsbLat * Math.PI) / 180),
          dy: (internalLat - readsbLat) * 111_320,
          t: utcClock(point.ts),
        }
      })
      .filter(Boolean)
  }, [detail])

  const currentOffset = useMemo(() => {
    if (!offsetHistory.length) return []
    return [offsetHistory[offsetHistory.length - 1]]
  }, [offsetHistory])

  return (
    <main className={styles.main}>
      <div className={styles.headerRow}>
        <h2>Position check</h2>
        <span className={styles.timestamp}>
          Updated {updatedAt ? utcClock(updatedAt) + ' UTC' : '—'}
        </span>
      </div>
      {selectedIcao && detail && (
        <section className={styles.detailBox}>
          <div className={styles.detailHeader}>
            <h3>{selectedIcao} comparison</h3>
            <button onClick={() => { setSelectedIcao(null); setDetail(null) }}>Close</button>
          </div>
          <div className={styles.statsGrid}>
            <div>Positions: {detail.summary?.samples ?? 0}</div>
            <div>Average distance: {fmt(detail.summary?.avg_horizontal_error_m)} m</div>
            <div>Largest distance: {fmt(detail.summary?.max_horizontal_error_m)} m</div>
            <div>Average altitude difference: {fmt(detail.summary?.avg_abs_altitude_delta_ft)} ft</div>
          </div>
          <div className={styles.chartGrid}>
            <div className={styles.chartCard}>
              <h4>Altitude, last few minutes (UTC)</h4>
              <ResponsiveContainer width="100%" height={240}>
                <LineChart data={chartData}>
                  <CartesianGrid strokeDasharray="3 3" />
                  <XAxis dataKey="t" minTickGap={24} />
                  <YAxis />
                  <Tooltip contentStyle={TOOLTIP} />
                  <Legend />
                  <Line type="monotone" dataKey="internalAltitude" name="Dashboard" stroke="#3fb950" dot={false} />
                  <Line type="monotone" dataKey="readsbAltitude" name="readsb" stroke="#388bfd" dot={false} />
                </LineChart>
              </ResponsiveContainer>
            </div>
            <div className={styles.chartCard}>
              <h4>Offset from readsb</h4>
              <ResponsiveContainer width="100%" height={240}>
                <ScatterChart>
                  <CartesianGrid strokeDasharray="3 3" />
                  <XAxis type="number" dataKey="dx" name="East/West" unit=" m" />
                  <YAxis type="number" dataKey="dy" name="North/South" unit=" m" />
                  <ReferenceLine x={0} stroke={LINE_STRONG} strokeDasharray="3 3" />
                  <ReferenceLine y={0} stroke={LINE_STRONG} strokeDasharray="3 3" />
                  <Tooltip contentStyle={TOOLTIP}
                    cursor={{ strokeDasharray: '3 3' }}
                    formatter={(value, name) => [fmt(value, 1), name === 'dx' ? 'East/West' : 'North/South']}
                    labelFormatter={(_, payload) => payload?.[0]?.payload?.t || ''}
                  />
                  <Scatter
                    data={offsetHistory}
                    fill="#f97316"
                    line={{ stroke: '#f97316', strokeWidth: 2 }}
                    name="Offset history"
                  />
                  <Scatter data={currentOffset} fill="#ef4444" name="Current" />
                </ScatterChart>
              </ResponsiveContainer>
            </div>
          </div>
        </section>
      )}

      <div className={styles.tableWrap}>
        <table className={styles.table}>
          <thead>
            <tr>
              <th>ICAO</th>
              <th>Callsign</th>
              <th>Dashboard position</th>
              <th>readsb position</th>
              <th>Altitude difference (ft)</th>
              <th>Distance (m)</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((row) => (
              <tr
                key={row.icao}
                className={selectedIcao === row.icao ? styles.selected : ''}
                onClick={() => setSelectedIcao(row.icao)}
              >
                <td>{row.icao}</td>
                <td>{row.callsign || '—'}</td>
                <td>{fmt(row.internal.lat, 4)}, {fmt(row.internal.lon, 4)}</td>
                <td>{fmt(row.readsb.lat, 4)}, {fmt(row.readsb.lon, 4)}</td>
                <td>{row.altitude_delta_ft?.toLocaleString() ?? '—'}</td>
                <td>{fmt(row.horizontal_error_m, 1)}</td>
              </tr>
            ))}
            {!rows.length && (
              <tr>
                <td colSpan={6} className={styles.empty}>{error ?? (updatedAt ? 'No aircraft with a position from both' : 'Loading…')}</td>
              </tr>
            )}
          </tbody>
        </table>
      </div>
    </main>
  )
}
