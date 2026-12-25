import { memo, useMemo } from 'react'
import {
  Bar, BarChart, CartesianGrid, ComposedChart, Line, LineChart, ReferenceLine, ResponsiveContainer,
  Scatter, Tooltip, XAxis, YAxis, ZAxis,
} from 'recharts'
import { useRadarTiming } from '../hooks/useRadarTiming.js'
import { useRadarTracks } from '../hooks/useRadarTracks'
import {
  GATE_DEG, ROUTES, burstPoints, errorBins, errorFigures, errorLimit, errorTrend, formatDeg, fromModel, rotationDrift, syncSegments, timingSource,
} from '../utils/radarTiming.js'
import { fmtClock, fmtPeriod } from '../utils/format'
import { TONES } from './RadarTable'
import styles from './RadarTimingWorkspace.module.css'

// One radar's own timing, for whichever radar on the code is chosen: how close replies come to its
// beam, and how steadily it is followed. Every number here is the radar's own.

const AXIS = { fill: '#b1bccb', fontSize: 11 }
const GRID = '#303b48'
const TOOLTIP = { background: '#161b22', border: '1px solid #30363d', fontSize: 12, color: '#c9d1d9' }
const LOCKED = '#3fb950'
const OTHER = '#8b949e'
const TREND = '#e6edf3'
const Y_WIDTH = 58 // both charts of times start here, and so does the strip above the second
const RIGHT = 16

const signed = (value, digits) => `${value > 0 ? '+' : ''}${value.toFixed(digits)}`
const ago = minutes => minutes > -0.5 ? 'now' : `${Math.round(-minutes)} min ago`

function Stat({ label, value, children }) {
  return (
    <div className={styles.stat}>
      <span>{label}</span>
      <strong>{value}</strong>
      {children && <span>{children}</span>}
    </div>
  )
}

// Every radar on the code with its state now. Choosing one shows its timing.
function RadarChooser({ radars, chosenId, onChoose }) {
  const { radars: listed } = useRadarTracks()
  const rows = new Map((listed ?? []).map(radar => [radar.id, radar]))
  return (
    <div className={styles.scroll}>
      <table className={styles.table}>
        <thead><tr><th>Radar</th><th>Sync</th><th>Rotation</th><th>Usual error</th></tr></thead>
        <tbody>
          {radars.map(radar => {
            const sync = rows.get(radar.id)?.sync
            return (
              <tr key={radar.id} data-chosen={radar.id === chosenId || undefined} onClick={() => onChoose(radar.id)}>
                <td>
                  <button type="button" aria-pressed={radar.id === chosenId} onClick={() => onChoose(radar.id)}>
                    <span className={styles.swatch} style={{ background: radar.colour }} aria-hidden="true" /> {radar.label}
                  </button> {rows.get(radar.id)?.pin?.note}
                </td>
                <td style={{ color: TONES[radar.sync.tone] }}>{radar.sync.label}</td>
                <td>{radar.periodS.toFixed(3)} s</td>
                <td>{sync?.usable ? formatDeg(sync.residual_deg) : '—'}</td>
              </tr>
            )
          })}
        </tbody>
      </table>
    </div>
  )
}

// A reply beyond the chart is an arrow at its edge.
function Reply({ cx, cy, payload }) {
  const fill = payload.usable ? LOCKED : OTHER
  if (!payload.clipped) return <circle cx={cx} cy={cy} r={2.5} fill={fill} fillOpacity={0.75} />
  const tip = payload.actual > 0 ? -1 : 1
  return <path d={`M${cx - 4} ${cy - 4 * tip}h8l-4 ${7 * tip}z`} fill={fill} />
}

function ErrorTooltip({ active, payload }) {
  const row = payload?.[0]?.payload
  if (!active || !row) return null
  const lines = row.icao
    ? [row.icao, `${formatDeg(Math.abs(row.actual), 2)} ${row.actual < 0 ? 'late' : 'early'}`, ago(row.minutes), !row.usable && 'Not locked then']
    : [`Median ${signed(row.middle, 2)}°`, ago(row.minutes)]
  return <div className={styles.tooltip}>{lines.filter(Boolean).map(line => <div key={line}>{line}</div>)}</div>
}

function BeamError({ timing }) {
  const { points, trend, bins, limit } = useMemo(() => {
    const limit = errorLimit(timing.bursts)
    return {
      limit, points: burstPoints(timing.bursts, timing.server_ts, { limitDeg: limit }),
      trend: errorTrend(timing.bursts, timing.server_ts, Math.round(timing.window_s / 60)), bins: errorBins(timing.bursts, limit),
    }
  }, [timing])
  const minutes = timing.window_s / 60
  const y = { type: 'number', allowDataOverflow: true, domain: [-limit, limit], ticks: [-1, -2 / 3, -1 / 3, 0, 1 / 3, 2 / 3, 1].map(part => part * limit), tick: AXIS }
  const margin = { top: 8, bottom: 4, left: 0 }
  return (
    <section className={styles.group} aria-labelledby="radar-error-title">
      <h4 id="radar-error-title">Beam error, last {minutes.toFixed(0)} minutes</h4>
      {points.length === 0 ? <p className={styles.empty}>No replies in the last {minutes.toFixed(0)} minutes.</p> : <>
        <p className={styles.lead}>How far the beam was from each aircraft when it replied. Good timing keeps the dots close to 0.</p>
        <div className={styles.error}>
          <ResponsiveContainer width="100%" height={260}>
            <ComposedChart margin={{ ...margin, right: RIGHT }}>
              <CartesianGrid stroke={GRID} vertical={false} />
              <XAxis type="number" dataKey="minutes" domain={[-minutes, 0]} ticks={[-minutes, -minutes * 2 / 3, -minutes / 3, 0]} tick={AXIS} tickFormatter={ago} />
              <YAxis {...y} width={Y_WIDTH} tickFormatter={v => `${signed(v, 0)}°`}
                label={{ value: 'Late − · + early', angle: -90, position: 'insideLeft', offset: 8, style: { textAnchor: 'middle' }, fill: AXIS.fill, fontSize: 11 }} />
              <ZAxis range={[14, 14]} />
              {limit > GATE_DEG && [-GATE_DEG, GATE_DEG].map(v => <ReferenceLine key={v} y={v} stroke="#d29922" strokeDasharray="4 4" />)}
              <ReferenceLine y={0} stroke="#8b949e" />
              <Tooltip content={<ErrorTooltip />} cursor={false} isAnimationActive={false} />
              <Scatter data={points} dataKey="miss" shape={<Reply />} isAnimationActive={false} />
              <Line data={trend} dataKey="middle" stroke={TREND} strokeWidth={2} dot={false} activeDot={false} isAnimationActive={false} />
            </ComposedChart>
          </ResponsiveContainer>
          <ResponsiveContainer width="100%" height={260}>
            <BarChart layout="vertical" data={bins} margin={{ ...margin, right: 8 }} barCategoryGap={1}>
              <XAxis type="number" tick={AXIS} allowDecimals={false} tickCount={3} />
              <YAxis type="category" dataKey="from" hide />
              <Tooltip contentStyle={TOOLTIP} cursor={{ fill: '#ffffff10' }} isAnimationActive={false}
                labelFormatter={(_, items) => items[0] && `${signed(items[0].payload.from, 1)}° to ${signed(items[0].payload.to, 1)}°`} />
              <Bar dataKey="locked" name="Locked" stackId="n" fill={LOCKED} isAnimationActive={false} />
              <Bar dataKey="other" name="Not locked" stackId="n" fill={OTHER} isAnimationActive={false} />
            </BarChart>
          </ResponsiveContainer>
        </div>
        <ul className={styles.legend}>
          <li><span className={styles.swatch} style={{ background: LOCKED }} aria-hidden="true" />Reply while locked</li>
          <li><span className={styles.swatch} style={{ background: OTHER }} aria-hidden="true" />While not locked</li>
          <li><span className={styles.line} style={{ background: TREND }} aria-hidden="true" />Median of each minute while locked</li>
          <li>▲▼ Beyond the chart</li>
          {limit > GATE_DEG && <li><span className={styles.line} style={{ background: '#d29922' }} aria-hidden="true" />Off the beam past {GATE_DEG}°</li>}
          <li>Bars: replies at each error</li>
        </ul>
      </>}
    </section>
  )
}

function Following({ timing }) {
  const history = timing.sync_history ?? []
  const segments = useMemo(() => syncSegments(history, timing.server_ts), [history, timing.server_ts])
  const { rows, limit, known } = useMemo(() => rotationDrift(history, timing.server_ts), [history, timing.server_ts])
  if (history.length === 0) return null
  const start = history[0].ts
  const span = Math.max(60, timing.server_ts - start)
  const minutes = span / 60
  return (
    <section className={styles.group} aria-labelledby="radar-following-title">
      <h4 id="radar-following-title">Sync and rotation, last {fmtPeriod(Math.round(minutes) * 60)}</h4>
      <div className={styles.strip} style={{ marginLeft: Y_WIDTH, marginRight: RIGHT }} role="img"
        aria-label={`Sync over time: ${segments.map(segment => `${segment.label} from ${fmtClock(segment.from)}`).join(', ')}`}>
        {segments.map(segment => (
          <span
            key={segment.from}
            style={{ left: `${(100 * (segment.from - start)) / span}%`, width: `${(100 * (segment.to - segment.from)) / span}%`, background: TONES[segment.tone] }}
            title={`${segment.label}${segment.reason ? ` · ${segment.reason}` : ''} · from ${fmtClock(segment.from)}`}
          />
        ))}
      </div>
      <ul className={styles.legend} style={{ marginLeft: Y_WIDTH }}>
        {[['good', 'Locked'], ['warn', 'Holding or acquiring'], ['none', 'Searching or no data']].map(([tone, label]) => (
          <li key={tone}><span className={styles.swatch} style={{ background: TONES[tone] }} aria-hidden="true" />{label}</li>
        ))}
      </ul>
      {known < 2 ? <p className={styles.empty}>The rotation is shown once the radar has been locked for a while.</p> : (
        <figure>
          <figcaption>Rotation while locked, ms from its median</figcaption>
          <ResponsiveContainer width="100%" height={150}>
            <LineChart data={rows} margin={{ top: 6, right: RIGHT, bottom: 4, left: 0 }}>
              <CartesianGrid stroke={GRID} vertical={false} />
              <XAxis type="number" dataKey="minutes" domain={[-minutes, 0]} ticks={[-minutes, -minutes * 2 / 3, -minutes / 3, 0]} tick={AXIS} tickFormatter={ago} />
              <YAxis domain={[-limit, limit]} ticks={[-limit, -limit / 2, 0, limit / 2, limit]} tick={AXIS} width={Y_WIDTH} tickFormatter={v => v > 0 ? `+${v}` : v} />
              <ReferenceLine y={0} stroke="#8b949e" />
              <Tooltip contentStyle={TOOLTIP} labelFormatter={ago} formatter={v => [`${signed(v, 3)} ms`, 'Rotation']} isAnimationActive={false} />
              <Line dataKey="ms" stroke="#58a6ff" strokeWidth={2} dot={false} isAnimationActive={false} />
            </LineChart>
          </ResponsiveContainer>
        </figure>
      )}
    </section>
  )
}

// How the timing was worked out, for checking the worker rather than the radar. In the disciplined
// mode the fit is the model's; jitter, frames and reference are the lane sync's, which runs beside it.
function Details({ timing }) {
  const latest = timing.sync_history?.at(-1) ?? null
  const lane = label => fromModel(latest) ? `Lane sync ${label}` : label.replace(/^./, c => c.toUpperCase())
  const frames = [...(timing.frames ?? [])].reverse().slice(0, 10)
  const steady = timing.anchor?.candidates ?? []
  return (
    <details className={styles.details}>
      <summary>Technical details</summary>
      <div className={styles.stats}>
        <Stat label="Timing from" value={timingSource(latest)} />
        <Stat label={fromModel(latest) ? 'Fit' : 'Residual'} value={formatDeg(latest?.residual_deg)} />
        <Stat label={lane('jitter')} value={formatDeg(latest?.jitter_deg)} />
        <Stat label={lane('frames')} value={latest ? `${latest.sync_frames} kept · ${latest.rejected_frames} rejected` : '—'} />
        <Stat label={lane('reference')} value={latest?.ref_icao ?? '—'} />
        <Stat label="No position" value={timing.population?.no_position ?? 0} />
        {ROUTES.map(route => <Stat key={route.key} label={`Matched: ${route.label.toLowerCase()}`} value={timing.routes?.[route.key] ?? 0} />)}
      </div>
      <div className={styles.pair}>
        {steady.length > 0 && (
          <table className={styles.table}>
            <caption>Steadiest aircraft</caption>
            <thead><tr><th>Aircraft</th><th>Bursts</th><th>Median</th><th>Spread</th></tr></thead>
            <tbody>
              {steady.map(c => (
                <tr key={c.icao}>
                  <td>{c.icao}{c.reference && <span className={styles.tag}>reference</span>}</td>
                  <td>{c.n}</td>
                  <td>{formatDeg(c.median_deg, 2)}</td>
                  <td>{formatDeg(c.mad_deg, 2)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
        {frames.length > 0 && (
          <table className={styles.table}>
            <caption>Latest lane sync frames</caption>
            <thead><tr><th>Frame</th><th>Age</th><th>Rotation</th><th>Reference</th><th>Quality</th><th>Aircraft</th></tr></thead>
            <tbody>
              {frames.map(f => (
                <tr key={`${f.frame_index}-${f.ts}`}>
                  <td>{f.frame_index}</td>
                  <td>{Math.max(0, timing.server_ts - f.ts).toFixed(0)} s</td>
                  <td>{Number.isFinite(f.period_s) ? `${f.period_s.toFixed(4)} s` : '—'}</td>
                  <td>{f.ref_icao}</td>
                  <td>{f.quality}</td>
                  <td>{f.n_obs}</td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </div>
      <p className={styles.lead}>
        Cursor {timing.cursor?.seq ?? 0}{timing.cursor?.reset ? ' (started again)' : ''} · {timing.bursts.length} bursts held ·
        sync history {timing.sync_history.length} entries · {timing.frames.length} frames
      </p>
    </details>
  )
}

function Timing({ timing }) {
  const figures = useMemo(() => errorFigures(timing.bursts), [timing.bursts])
  const period = timing.sync_history?.at(-1)?.period_s
  const replies = figures.replies ? `of ${figures.replies.toLocaleString()} replies while locked` : 'no replies while locked'
  return (
    <>
      <div className={styles.stats}>
        <Stat label="Median error" value={formatDeg(figures.median, 2)}>{replies}</Stat>
        <Stat label="90% within" value={formatDeg(figures.p90)}>{replies}</Stat>
        <Stat label="Off the beam" value={figures.replies ? `${(100 * figures.off / figures.replies).toFixed(1)}%` : '—'}>{figures.replies > 0 && `${figures.off} by over ${GATE_DEG}°`}</Stat>
        <Stat label="Rotation" value={Number.isFinite(period) ? `${period.toFixed(4)} s` : '—'}>{Number.isFinite(period) && `${(60 / period).toFixed(1)} rpm`}</Stat>
      </div>
      <BeamError timing={timing} />
      <Following timing={timing} />
      <Details timing={timing} />
    </>
  )
}

function RadarTimingWorkspace({ radars, chosenId, onChoose }) {
  const { data: timing, failed } = useRadarTiming(chosenId)
  const radar = radars.find(r => r.id === chosenId) ?? null
  const current = timing?.id === chosenId ? timing : null
  return (
    <section className={styles.card} data-view="radar-timing">
      {radars.length > 1 && <RadarChooser radars={radars} chosenId={chosenId} onChoose={onChoose} />}
      <header className={styles.header}>
        <h3>{radar ? `Radar ${radar.label}` : 'Radar timing'}</h3>
        {radar && <span className={styles.state} data-tone={radar.sync.tone}>{radar.sync.label}</span>}
        {radar?.sync.reason && <span className={styles.reason} role="status">{radar.sync.reason}</span>}
        {failed && <span className={styles.muted} role="status">{current ? `Not updated since ${fmtClock(current.server_ts)}. Retrying.` : 'Could not load. Retrying.'}</span>}
      </header>
      {radars.length === 0 && <p className={styles.empty}>No radar located on this code yet.</p>}
      {radars.length > 0 && !current && !failed && <p className={styles.empty}>Loading…</p>}
      {current && radar && <Timing timing={current} />}
    </section>
  )
}

export default memo(RadarTimingWorkspace)
