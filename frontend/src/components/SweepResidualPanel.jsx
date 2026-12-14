import { memo, useEffect, useMemo, useRef, useState } from 'react'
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

function ResidualTooltip({ row, geometry }) {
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
  const canvas = useRef(null)
  const samples = useRef([])
  const [hover, setHover] = useState(null)
  const [width, setWidth] = useState(0)
  const [visible, setVisible] = useState(false)

  useEffect(() => {
    const resize = new ResizeObserver(([entry]) => setWidth(entry.contentRect.width))
    const visibility = new IntersectionObserver(([entry]) => setVisible(entry.isIntersecting))
    resize.observe(canvas.current)
    visibility.observe(canvas.current)
    return () => { resize.disconnect(); visibility.disconnect() }
  }, [])

  // Keep the scatter layer out of React reconciliation. One draw handles the
  // entire batch, and an offscreen plot catches up when it comes into view.
  useEffect(() => {
    if (!visible || width < 100) return
    const el = canvas.current
    const ratio = Math.min(window.devicePixelRatio, 3)
    const pixels = Math.round(width * ratio)
    if (el.width !== pixels || el.height !== Math.round(245 * ratio)) {
      el.width = pixels
      el.height = Math.round(245 * ratio)
    }
    const ctx = el.getContext('2d')
    ctx.setTransform(ratio, 0, 0, ratio, 0, 0)
    ctx.clearRect(0, 0, width, 245)
    const left = 65
    const right = width - 22
    const span = Math.ceil(Math.max(10, ...points.map(p => Math.abs(geometry ? p.geometryMs : p.residualMs)),
      ...(!geometry ? sweeps.map(s => Math.abs(s.medianResidualMs)) : [])) / 2) * 2
    const extent = geometry ? 360 : Math.ceil(Math.max(1, ...points.map(p => p.elapsedS), ...sweeps.map(s => s.elapsedS)) / 4) * 4
    const x = v => left + (right - left) * v / extent
    const y = v => 105 - 92 * v / span
    const palette = getComputedStyle(el)
    const colour = name => palette.getPropertyValue('--radar-residual-' + name)
    ctx.font = '12px system-ui'
    ctx.fillStyle = '#a1aab6'
    ctx.setLineDash([3, 5])
    for (let i = 0; i <= 4; i++) {
      const value = (2 - i) * span / 2
      const tick = i * extent / 4
      ctx.textAlign = 'right'
      ctx.fillText(value + ' ms', left - 8, y(value) + 4)
      ctx.strokeStyle = colour(value === 0 ? 'zero' : 'grid')
      ctx.beginPath()
      ctx.moveTo(left, y(value))
      ctx.lineTo(right, y(value))
      ctx.stroke()
      ctx.strokeStyle = colour('grid')
      ctx.beginPath()
      ctx.moveTo(x(tick), 13)
      ctx.lineTo(x(tick), 197)
      ctx.stroke()
      ctx.textAlign = 'center'
      if (width > 320 || i % 2 === 0) ctx.fillText(tick + (geometry ? '°' : 's'), x(tick), 215)
    }
    ctx.fillText(geometry ? 'Bearing from radar' : 'Elapsed sweep time', (left + right) / 2, 238)
    const hits = []
    ctx.fillStyle = colour('burst')
    ctx.globalAlpha = 0.55
    for (const row of points) {
      const px = x(geometry ? row.bearingDeg : row.elapsedS)
      const py = y(geometry ? row.geometryMs : row.residualMs)
      hits.push({ px, py, row })
      ctx.beginPath()
      ctx.arc(px, py, 3.5, 0, Math.PI * 2)
      ctx.fill()
    }
    ctx.globalAlpha = 1
    if (!geometry) {
      ctx.fillStyle = colour('median')
      for (const row of sweeps) {
        const px = x(row.elapsedS)
        const py = y(row.medianResidualMs)
        hits.push({ px, py, row })
        ctx.beginPath()
        ctx.moveTo(px, py - 6)
        ctx.lineTo(px + 4, py)
        ctx.lineTo(px, py + 6)
        ctx.lineTo(px - 4, py)
        ctx.fill()
      }
    }
    samples.current = hits
  }, [geometry, points, sweeps, visible, width])

  function inspect(event) {
    const box = event.currentTarget.getBoundingClientRect()
    let best = 100
    let closest = null
    for (const point of samples.current) {
      const d = (event.clientX - box.left - point.px) ** 2 + (event.clientY - box.top - point.py) ** 2
      if (d <= best) {
        best = d
        closest = point
      }
    }
    setHover(closest)
  }
  return (
    <div className={styles.plot} role="group" aria-label={title}>
      <h4>{title}</h4>
      <p>{geometry ? 'Each sweep’s common offset is removed.' : 'Dots are burst centres. Diamonds are sweep medians.'}</p>
      <canvas ref={canvas} className={styles.scatter} role="img" aria-label={title + ' in milliseconds'}
        onPointerMove={inspect} onPointerLeave={() => setHover(null)} />
      {hover && <div className={styles.readout} style={{ left: Math.max(0, Math.min(width - 200, hover.px + 8)), bottom: 245 - hover.py }}>
        <ResidualTooltip row={hover.row} geometry={geometry} />
      </div>}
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
