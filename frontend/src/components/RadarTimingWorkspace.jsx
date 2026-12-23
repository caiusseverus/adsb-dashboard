import { memo, useMemo } from 'react'
import {
  Bar, BarChart, CartesianGrid, Line, LineChart, ReferenceArea, ReferenceLine, ResponsiveContainer,
  Scatter, ScatterChart, Tooltip, XAxis, YAxis, ZAxis,
} from 'recharts'
import { useRadarTiming } from '../hooks/useRadarTiming.js'
import {
  GATE_DEG, ROUTES, burstPoints, formatDeg, fromModel, missHistogram, syncSegments, syncState, timingSource,
} from '../utils/radarTiming.js'
import styles from './RadarTimingWorkspace.module.css'

// One radar's own timing (stage 4b-3 of retiring the code-level sync): the four chart groups the
// selected code used to show for its one timing radar, now for whichever radar on the code is
// chosen. Every number here is the radar's own: its sync, and its bursts' misses against its beam.

const AXIS = { fill: '#b1bccb', fontSize: 11 }
const GRID = '#303b48'
const TOOLTIP = { background: '#161b22', border: '1px solid #30363d', fontSize: 12, color: '#c9d1d9' }
const TONE_COLOUR = { good: '#3fb950', warn: '#d29922', bad: '#f85149', none: '#6e7681' }

function Stat({ label, value, title }) {
  return (
    <div className={styles.stat} title={title}>
      <span>{label}</span>
      <strong>{value}</strong>
    </div>
  )
}

function RadarChooser({ radars, chosenId, onChoose }) {
  if (radars.length < 2) return null
  return (
    <div className={styles.chooser} role="tablist" aria-label="Radars on this code">
      {radars.map(radar => (
        <button
          key={radar.id}
          type="button"
          role="tab"
          aria-selected={radar.id === chosenId}
          className={styles.chooserButton}
          onClick={() => onChoose(radar.id)}
        >
          <span className={styles.swatch} style={{ background: radar.colour }} aria-hidden="true" />
          {radar.label}
          <span className={styles.chooserState}>{radar.beam?.usable ? 'usable' : 'not usable'}</span>
        </button>
      ))}
    </div>
  )
}

function RotationAlignment({ timing }) {
  const points = useMemo(() => burstPoints(timing.bursts, timing.server_ts), [timing])
  const byRoute = useMemo(() => ROUTES.map(route => ({ ...route, points: points.filter(p => p.route === route.key) })), [points])
  const windowMin = timing.window_s / 60
  // The server keeps at most a set number of bursts a radar; a busy one fills it before the window.
  const oldest = timing.bursts[0]?.ts
  const heldMin = oldest != null ? (timing.server_ts - oldest) / 60 : null
  return (
    <section className={styles.group} aria-labelledby="radar-alignment-title">
      <h4 id="radar-alignment-title">Rotation alignment</h4>
      <p className={styles.lead}>
        How far each aircraft was from where this radar&apos;s beam pointed when its burst arrived, judged before the burst
        updated its timing ({timingSource(timing.sync_history?.at(-1)).toLowerCase()}). The signed residual is observed minus predicted bearing; negative means late for a clockwise beam. Inside the shaded band (±{GATE_DEG}°) a burst is on the beam.
        {heldMin != null && heldMin < windowMin - 1 && ` Its ${timing.bursts.length} most recent bursts go back ${heldMin.toFixed(0)} minutes.`}
      </p>
      <ul className={styles.legend}>
        {byRoute.map(route => (
          <li key={route.key}>
            <span className={styles.swatch} style={{ background: route.colour }} aria-hidden="true" />
            {route.label} · {timing.routes?.[route.key] ?? 0}
          </li>
        ))}
      </ul>
      {points.length === 0 ? (
        <p className={styles.empty}>No bursts with a position placed to this radar in the last {windowMin.toFixed(0)} minutes.</p>
      ) : (
        <ResponsiveContainer width="100%" height={260}>
          <ScatterChart margin={{ top: 8, right: 16, bottom: 18, left: 0 }}>
            <CartesianGrid stroke={GRID} strokeDasharray="3 3" />
            <ReferenceArea y1={-GATE_DEG} y2={GATE_DEG} fill="#3fb950" fillOpacity={0.06} />
            <ReferenceLine y={0} stroke="#6e7681" />
            <XAxis type="number" dataKey="minutes" domain={[-windowMin, 0]} tick={AXIS} tickFormatter={v => `${Math.round(v)}m`}
              label={{ value: 'minutes ago', position: 'insideBottom', offset: -8, fill: 'var(--text-muted)', fontSize: 11 }} />
            <YAxis type="number" dataKey="miss" domain={[-30, 30]} ticks={[-30, -20, -10, 0, 10, 20, 30]} tick={AXIS} width={44}
              tickFormatter={v => `${v}°`} />
            <ZAxis range={[14, 14]} />
            <Tooltip contentStyle={TOOLTIP} cursor={false}
              formatter={(value, name, item) => name === 'miss' ? [formatDeg(item.payload.actual, 2), 'miss'] : [value, name]}
              labelFormatter={() => ''} />
            {byRoute.map(route => (
              <Scatter key={route.key} name={route.label} data={route.points} fill={route.colour} fillOpacity={0.75} isAnimationActive={false} />
            ))}
          </ScatterChart>
        </ResponsiveContainer>
      )}
    </section>
  )
}

function SyncStatus({ timing }) {
  const history = timing.sync_history ?? []
  const latest = history[history.length - 1] ?? null
  const segments = useMemo(() => syncSegments(history, timing.server_ts), [history, timing.server_ts])
  const start = history[0]?.ts ?? timing.server_ts
  const span = Math.max(1, timing.server_ts - start)
  const series = useMemo(() => {
    const periods = history.map(h => h.period_s).filter(Number.isFinite)
    const median = periods.length ? [...periods].sort((a, b) => a - b)[Math.floor(periods.length / 2)] : null
    return history.map(h => ({
      minutes: (h.ts - timing.server_ts) / 60,
      residual: h.residual_deg, jitter: h.jitter_deg,
      periodMs: Number.isFinite(h.period_s) && median != null ? (h.period_s - median) * 1000 : null,
    }))
  }, [history, timing.server_ts])
  const historyMin = Math.max(1, span / 60)
  const state = syncState(latest)
  // In the disciplined mode the residual is the model's fit; jitter, frames and reference are the lane sync's.
  const model = fromModel(latest)
  const lane = label => model ? `Lane sync ${label.toLowerCase()}` : label
  return (
    <section className={styles.group} aria-labelledby="radar-sync-title">
      <h4 id="radar-sync-title">Sync status and residuals</h4>
      <div className={styles.stats}>
        <Stat label="Timing from" value={timingSource(latest)}
          title={model ? 'The disciplined model gives this radar\'s beam; the lane sync runs beside it' : 'This radar\'s lane sync gives its beam'} />
        <Stat label="Now" value={state.label} title={state.reason ?? undefined} />
        <Stat label="Period" value={Number.isFinite(latest?.period_s) ? `${latest.period_s.toFixed(4)} s` : '—'} />
        <Stat label={model ? 'Fit' : 'Residual'} value={formatDeg(latest?.residual_deg)}
          title={model ? 'Median miss of the latest bursts within the gate, against the model\'s beam' : 'Average miss of the frames the sync accepted'} />
        <Stat label={lane('Jitter')} value={formatDeg(latest?.jitter_deg)} />
        <Stat label={lane('Frames')} value={latest ? `${latest.sync_frames} kept · ${latest.rejected_frames} rejected` : '—'} />
        <Stat label={lane('Reference')} value={latest?.ref_icao ?? '—'} title="The aircraft the lane sync measures its phase from" />
      </div>
      {state.reason && <p className={styles.reason} role="status">{state.reason}</p>}
      <div className={styles.strip} aria-label="Sync state over time">
        {segments.map(segment => (
          <span
            key={segment.from}
            className={styles.stripSegment}
            style={{ left: `${(100 * (segment.from - start)) / span}%`, width: `${(100 * (segment.to - segment.from)) / span}%`, background: TONE_COLOUR[segment.tone] }}
            title={`${segment.label}${segment.reason ? ` · ${segment.reason}` : ''} · from ${new Date(segment.from * 1000).toLocaleTimeString()}`}
          />
        ))}
      </div>
      <ul className={styles.legend}>
        {[['good', 'Usable'], ['warn', 'Holding'], ['bad', 'Not usable']].map(([tone, label]) => (
          <li key={tone}><span className={styles.swatch} style={{ background: TONE_COLOUR[tone] }} aria-hidden="true" />{label}</li>
        ))}
        <li className={styles.muted}>last {historyMin < 90 ? `${historyMin.toFixed(0)} minutes` : `${(historyMin / 60).toFixed(1)} hours`}</li>
      </ul>
      {series.length > 1 && (
        <div className={styles.pair}>
          <figure>
            <figcaption>{model ? 'Model fit and lane sync jitter (degrees)' : 'Residual and jitter (degrees)'}</figcaption>
            <ResponsiveContainer width="100%" height={170}>
              <LineChart data={series} margin={{ top: 6, right: 12, bottom: 4, left: 0 }}>
                <CartesianGrid stroke={GRID} strokeDasharray="3 3" vertical={false} />
                <XAxis type="number" dataKey="minutes" domain={['dataMin', 0]} tick={AXIS} tickFormatter={v => `${Math.round(v)}m`} />
                <YAxis tick={AXIS} width={36} />
                <Tooltip contentStyle={TOOLTIP} labelFormatter={v => `${Math.abs(v).toFixed(1)} min ago`} formatter={v => formatDeg(v, 2)} />
                <Line dataKey="residual" name={model ? 'fit' : 'residual'} stroke="#388bfd" strokeWidth={2} dot={false} isAnimationActive={false} connectNulls />
                <Line dataKey="jitter" name={model ? 'lane sync jitter' : 'jitter'} stroke="#bc8cff" strokeWidth={2} dot={false} isAnimationActive={false} connectNulls />
              </LineChart>
            </ResponsiveContainer>
            <ul className={styles.legend}>
              <li><span className={styles.swatch} style={{ background: '#388bfd' }} aria-hidden="true" />{model ? 'Model fit' : 'Residual'}</li>
              <li><span className={styles.swatch} style={{ background: '#bc8cff' }} aria-hidden="true" />{model ? 'Lane sync jitter' : 'Jitter'}</li>
            </ul>
          </figure>
          <figure>
            <figcaption>Period, from its median (ms)</figcaption>
            <ResponsiveContainer width="100%" height={170}>
              <LineChart data={series} margin={{ top: 6, right: 12, bottom: 4, left: 0 }}>
                <CartesianGrid stroke={GRID} strokeDasharray="3 3" vertical={false} />
                <XAxis type="number" dataKey="minutes" domain={['dataMin', 0]} tick={AXIS} tickFormatter={v => `${Math.round(v)}m`} />
                <YAxis tick={AXIS} width={44} />
                <ReferenceLine y={0} stroke="#6e7681" />
                <Tooltip contentStyle={TOOLTIP} labelFormatter={v => `${Math.abs(v).toFixed(1)} min ago`} formatter={v => `${Number(v).toFixed(3)} ms`} />
                <Line dataKey="periodMs" name="period" stroke="#d29922" strokeWidth={2} dot={false} isAnimationActive={false} connectNulls />
              </LineChart>
            </ResponsiveContainer>
          </figure>
        </div>
      )}
    </section>
  )
}

function PhaseAnchor({ timing }) {
  const bins = useMemo(() => missHistogram(timing.bursts), [timing.bursts])
  const usable = timing.population?.while_usable
  const all = timing.population?.all
  const anchor = timing.anchor ?? { candidates: [] }
  return (
    <section className={styles.group} aria-labelledby="radar-anchor-title">
      <h4 id="radar-anchor-title">Phase anchor and population</h4>
      <div className={styles.stats}>
        <Stat label="Bursts while usable" value={usable?.n ?? 0} />
        <Stat label="Median miss" value={formatDeg(usable?.median_deg, 2)} title="Near 0° when the radar's phase is right" />
        <Stat label="Spread" value={formatDeg(usable?.mad_deg, 2)} title="Median absolute deviation about the median" />
        <Stat label="90 % within" value={formatDeg(usable?.p90_abs_deg)} />
        <Stat label="Off the beam" value={`${all?.off_beam ?? 0} of ${all?.n ?? 0}`} title={`Beyond ${GATE_DEG}°, over every burst placed to it`} />
        <Stat label="No position" value={timing.population?.no_position ?? 0} title="Bursts whose aircraft had no fresh position" />
      </div>
      <div className={styles.pair}>
        <figure>
          <figcaption>Misses while usable (1° bins; beyond ±20° in the end bins)</figcaption>
          <ResponsiveContainer width="100%" height={170}>
            <BarChart data={bins} margin={{ top: 6, right: 12, bottom: 4, left: 0 }} barCategoryGap={1}>
              <CartesianGrid stroke={GRID} strokeDasharray="3 3" vertical={false} />
              <XAxis dataKey="from" tick={AXIS} tickFormatter={v => `${v}°`} interval={4} />
              <YAxis tick={AXIS} width={36} allowDecimals={false} />
              <Tooltip contentStyle={TOOLTIP} labelFormatter={v => `${v}° to ${v + 1}°`} formatter={v => [v, 'bursts']} />
              <Bar dataKey="count" fill="#3fb950" radius={[3, 3, 0, 0]} isAnimationActive={false} />
            </BarChart>
          </ResponsiveContainer>
        </figure>
        <figure>
          <figcaption>
            Aircraft the misses agree best on · {anchor.aircraft ?? 0} heard · {fromModel(timing.sync_history?.at(-1)) ? 'lane sync ' : ''}reference {anchor.ref_icao ?? '—'}
          </figcaption>
          {anchor.candidates.length === 0 ? (
            <p className={styles.empty}>No aircraft with enough bursts yet.</p>
          ) : (
            <table className={styles.table}>
              <thead><tr><th>Aircraft</th><th>Bursts</th><th>Median</th><th>Spread</th></tr></thead>
              <tbody>
                {anchor.candidates.map(c => (
                  <tr key={c.icao} data-reference={c.reference || undefined}>
                    <td>{c.icao}{c.reference && <span className={styles.tag}>reference</span>}</td>
                    <td>{c.n}</td>
                    <td>{formatDeg(c.median_deg, 2)}</td>
                    <td>{formatDeg(c.mad_deg, 2)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </figure>
      </div>
    </section>
  )
}

function Debug({ timing }) {
  const frames = [...(timing.frames ?? [])].reverse().slice(0, 10)
  return (
    <section className={styles.group} aria-labelledby="radar-debug-title">
      <h4 id="radar-debug-title">Debug</h4>
      <p className={styles.lead}>
        Cursor {timing.cursor?.seq ?? 0}{timing.cursor?.reset ? ' (started again)' : ''} · {timing.bursts.length} bursts held ·
        sync history {timing.sync_history.length} entries · {timing.frames.length} frames
      </p>
      {frames.length > 0 && (
        <table className={styles.table}>
          <caption>Frames of the lane sync{fromModel(timing.sync_history?.at(-1)) ? ', which runs beside the disciplined model' : ''}</caption>
          <thead><tr><th>Frame</th><th>Age</th><th>Period</th><th>Reference</th><th>Quality</th><th>Aircraft</th></tr></thead>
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
    </section>
  )
}

function RadarTimingWorkspace({ radars, chosenId, onChoose, debugMode = false }) {
  const { data: timing, failed } = useRadarTiming(chosenId)
  const radar = radars.find(r => r.id === chosenId) ?? null
  const current = timing?.id === chosenId ? timing : null
  return (
    <section className={styles.card} data-view="radar-timing">
      <header className={styles.header}>
        <h3>{radar ? `Radar ${radar.label} timing` : 'Radar timing'}</h3>
        {current && (
          <span className={styles.state} data-tone={syncState(current.sync_history.at(-1)).tone}>
            {syncState(current.sync_history.at(-1)).label}
          </span>
        )}
        {failed && <span className={styles.muted} role="status">Could not read this radar&apos;s timing; showing the last read.</span>}
      </header>
      <RadarChooser radars={radars} chosenId={chosenId} onChoose={onChoose} />
      {radars.length === 0 && <p className={styles.empty}>No confirmed radar on this code yet, so there is no radar timing to show.</p>}
      {radars.length > 0 && !current && !failed && <p className={styles.empty}>Reading this radar&apos;s timing…</p>}
      {current && (
        <>
          <RotationAlignment timing={current} />
          <SyncStatus timing={current} />
          <PhaseAnchor timing={current} />
          {debugMode && <Debug timing={current} />}
        </>
      )}
    </section>
  )
}

export default memo(RadarTimingWorkspace)
