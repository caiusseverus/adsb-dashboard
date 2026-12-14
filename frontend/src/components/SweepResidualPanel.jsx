import { memo, useMemo, useState } from 'react'
import {
  CartesianGrid, ReferenceLine, ResponsiveContainer, Scatter, ScatterChart, Tooltip, XAxis, YAxis,
} from 'recharts'
import { getOperationalPeriodTriple } from '../utils/radarSync'
import { buildSweepResiduals } from '../utils/sweepResiduals'
import { degSuffix, describeRotation } from '../utils/rotation'
import styles from './SweepResidualPanel.module.css'

function captureModel(site, sync) {
  const periodS = getOperationalPeriodTriple(sync)?.effective
  if (site?.status !== 'LOCALISED' || !sync?.usable || sync.phase_authority !== 'go_runtime'
    || ![site.lat, site.lon, periodS, sync.phase_epoch_us, sync.phase_offset_deg].every(Number.isFinite)
    || periodS <= 0) {
    return null
  }
  return {
    lat: site.lat,
    lon: site.lon,
    periodS,
    epochUs: sync.phase_epoch_us,
    phaseDeg: sync.phase_offset_deg,
    propDelayEnabled: Boolean(sync.prop_delay_enabled),
  }
}

function ResidualTooltip({ active, payload, geometry }) {
  const row = payload?.[0]?.payload
  if (!active || !row) return null
  const value = geometry ? row.geometryMs : (row.residualMs ?? row.medianResidualMs)
  return (
    <div className={styles.tooltip}>
      <strong>{row.icao ? `Aircraft ${row.icao} · sweep ${row.frameIndex}` : 'Sweep median'}</strong>
      <span>{geometry ? `${row.bearingDeg.toFixed(1)}° bearing` : `${row.elapsedS.toFixed(2)} s elapsed`}</span>
      <span>{value.toFixed(1)} ms</span>
    </div>
  )
}

function ResidualPlot({ geometry = false, points, sweeps }) {
  const title = geometry ? 'Site geometry by radar bearing' : 'Arrival error over time'
  const xKey = geometry ? 'bearingDeg' : 'elapsedS'
  const yKey = geometry ? 'geometryMs' : 'residualMs'
  const sweepMedians = geometry ? [] : sweeps.map(sweep => ({
    ...sweep, residualMs: sweep.medianResidualMs,
  }))
  const span = Math.max(10, ...points.map(point => Math.abs(point[yKey])),
    ...sweepMedians.map(sweep => Math.abs(sweep.residualMs)))
  return (
    <div className={styles.plot} role="group" aria-label={title}>
      <h4>{title}</h4>
      <p>{geometry ? 'Each sweep’s common offset is removed.' : 'Dots are burst centres. Diamonds are sweep medians.'}</p>
      <ResponsiveContainer width="100%" height={245}>
        <ScatterChart margin={{ top: 10, right: 20, bottom: 24, left: 6 }}>
          <CartesianGrid stroke="var(--radar-residual-grid)" strokeDasharray="3 5" />
          <XAxis
            type="number" dataKey={xKey} domain={geometry ? [0, 360] : [0, 'auto']}
            ticks={geometry ? [0, 90, 180, 270, 360] : undefined}
            tickFormatter={value => geometry ? `${value}°` : `${value}s`}
            label={{ value: geometry ? 'Bearing from radar' : 'Elapsed sweep time', position: 'bottom', offset: 8 }}
          />
          <YAxis
            type="number" dataKey={yKey} domain={[-span, span]} width={62}
            tickFormatter={value => `${Math.round(value)} ms`}
          />
          <ReferenceLine y={0} stroke="var(--radar-residual-zero)" />
          <Tooltip cursor={false} content={<ResidualTooltip geometry={geometry} />} />
          <Scatter name="Burst centre" data={points} fill="var(--radar-residual-burst)" fillOpacity={0.55}
            isAnimationActive={false} shape="circle" yAxisId={0}
          />
          {!geometry && (
            <Scatter name="Sweep median" data={sweepMedians} fill="var(--radar-residual-median)"
              isAnimationActive={false} shape="diamond" yAxisId={0}
            />
          )}
        </ScatterChart>
      </ResponsiveContainer>
    </div>
  )
}

function SweepResidualPanel({ frameData, site, referenceSite, sync }) {
  const [frozen, setFrozen] = useState(null)
  const live = useMemo(() => captureModel(site, sync), [
    site?.status, site?.lat, site?.lon, sync?.usable, sync?.phase_authority,
    sync?.phase_epoch_us, sync?.phase_offset_deg, sync?.prop_delay_enabled,
    sync?.effective_period_s, sync?.base_period_s, sync?.period_delta_s, sync?.period_authority,
  ])
  const latestUs = frameData?.latest_arrival_us
  const clockReset = frozen && Number.isFinite(latestUs) && latestUs < frozen.latestUs
  const model = frozen?.model ?? live
  const comparisonSite = frozen ? frozen.referenceSite : referenceSite
  const diagnostics = useMemo(
    () => (model && !clockReset ? buildSweepResiduals(frameData?.frames ?? [], model, {
      afterUs: frozen?.afterUs,
    }) : null),
    [frameData?.frames, model, frozen, clockReset],
  )
  const pointCount = diagnostics?.points.length ?? 0
  const canFreeze = live && Number.isFinite(latestUs) && latestUs > 0
  const comparisonGeometryMs = useMemo(() => {
    if (!pointCount || ![comparisonSite?.lat, comparisonSite?.lon].every(Number.isFinite)) return null
    return buildSweepResiduals(
      frameData.frames,
      { ...model, lat: comparisonSite.lat, lon: comparisonSite.lon },
      { afterUs: frozen?.afterUs },
    ).medianAbsGeometryMs
  }, [pointCount, frameData?.frames, model, comparisonSite?.lat, comparisonSite?.lon, frozen?.afterUs])

  return (
    <section className={styles.panel} aria-label="Sweep residual diagnosis">
      <div className={styles.header}>
        <div>
          <h3>Sweep residual diagnosis</h3>
          <p>{frozen ? 'Frozen site, period and phase · later bursts only' : 'Current model applied to recent sweeps'}</p>
        </div>
        <button type="button" disabled={!frozen && !canFreeze}
          onClick={() => setFrozen(frozen ? null : {
            model: live, latestUs, afterUs: Math.max(latestUs, live.epochUs), referenceSite,
          })}
        >
          {frozen ? 'Return to current model' : 'Freeze model for later sweeps'}
        </button>
      </div>
      {clockReset ? (
        <p>The receiver timestamp moved backwards. Return to the current model before starting another check.</p>
      ) : pointCount === 0 && frameData?.frames_enabled === false ? (
        <p>Sweep frames are turned off. They reach this page only with radar diagnostics on (RADAR_DIAGNOSTICS=1), which adds load; radar location and sync do not need them.</p>
      ) : pointCount === 0 ? (
        <p>{frozen ? 'Waiting for later sweeps with positioned aircraft.'
          : model ? 'Waiting for sweeps with positioned aircraft.'
            : 'A located site and usable beam phase are needed.'}</p>
      ) : (
        <>
          <div className={styles.metrics}>
            <span>{model.periodS.toFixed(6)} s period</span>
            <span>{diagnostics.sweeps.length} sweeps · {pointCount} burst centres</span>
            {Number.isFinite(diagnostics.phaseOffsetMs) && (
              <span>Initial timing offset {diagnostics.phaseOffsetMs.toFixed(1)} ms{degSuffix(diagnostics.phaseOffsetMs, model.periodS)}</span>
            )}
            {Number.isFinite(diagnostics.periodErrorMs) && (
              <span>Timing drift {diagnostics.periodErrorMs >= 0 ? '+' : ''}{diagnostics.periodErrorMs.toFixed(1)} ms/sweep{degSuffix(diagnostics.periodErrorMs, model.periodS)}</span>
            )}
            {Number.isFinite(diagnostics.medianAbsGeometryMs) && (
              <span>Median absolute geometry residual {diagnostics.medianAbsGeometryMs.toFixed(1)} ms{degSuffix(diagnostics.medianAbsGeometryMs, model.periodS)}</span>
            )}
            {Number.isFinite(comparisonGeometryMs) && (
              <span title="The same bursts measured from the radar's fitted place instead of its pin">Fitted place, same bursts {comparisonGeometryMs.toFixed(1)} ms</span>
            )}
          </div>
          <div className={styles.plots}>
            <ResidualPlot points={diagnostics.points} sweeps={diagnostics.sweeps} />
            <ResidualPlot geometry points={diagnostics.points} sweeps={diagnostics.sweeps} />
          </div>
          <p className={styles.note}>
            Positive means late. A shared offset suggests phase error, drift suggests period error, and recurring differences by bearing suggest a geometry error.
            {' '}{describeRotation(model.periodS)}.
          </p>
          <details className={styles.guide}>
            <summary>Reading the residuals</summary>
            <p>Patterns to look for. Each suggests a cause; none proves one.</p>
            <table>
              <thead><tr><th>Pattern</th><th>Possible cause</th></tr></thead>
              <tbody>
                <tr><td>Every sweep offset by the same amount</td><td>Phase error: the sweep's timing is shifted</td></tr>
                <tr><td>Offset growing sweep by sweep</td><td>Period error: the turn is slightly longer or shorter than modelled</td></tr>
                <tr><td>Two separate bands</td><td>Two radars on the code mixed together</td></tr>
                <tr><td>Scatter widening over time</td><td>Timing losing hold, often as traffic thins</td></tr>
                <tr><td>The same difference at the same bearing each sweep</td><td>Geometry error: the radar's place is off</td></tr>
              </tbody>
            </table>
          </details>
        </>
      )}
    </section>
  )
}

export default memo(SweepResidualPanel)
