import { memo, useEffect, useMemo, useRef, useState } from 'react'
import { getOperationalPeriodTriple } from '../utils/radarSync'
import { SweepHeatmap, PolarResiduals, ModelComparison } from './SweepEvidence'
import { buildSweepResiduals, compareSweepModels, modelsAtArrival, sweepSectors } from '../utils/sweepResiduals'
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

function ResidualPlot({ geometry = false, points, sweeps, span, sectors, drift, periodS }) {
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
    const start = geometry ? 0 : Math.floor(Math.min(0, ...points.map(p => p.elapsedS)))
    const extent = geometry ? 360 : Math.ceil((Math.max(1, ...points.map(p => p.elapsedS), ...sweeps.map(s => s.elapsedS)) - start) / 4) * 4
    const x = v => left + (right - left) * (v - start) / extent
    const y = v => 105 - 92 * Math.max(-1, Math.min(1, v / span))
    const palette = getComputedStyle(el)
    const colour = name => palette.getPropertyValue('--radar-residual-' + name)
    ctx.font = '12px system-ui'
    ctx.fillStyle = '#a1aab6'
    ctx.setLineDash([3, 5])
    for (let i = 0; i <= 4; i++) {
      const value = (2 - i) * span / 2
      const tick = start + i * extent / 4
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
    ctx.setLineDash([])
    ctx.strokeStyle = colour('median')
    ctx.lineWidth = 2
    ctx.beginPath()
    if (geometry) {
      sectors.forEach((sector, i) => {
        if (!sector) return
        const mid = x((i + .5) * 15)
        ctx.moveTo(mid, y(sector.low))
        ctx.lineTo(mid, y(sector.high))
        ctx.moveTo(x(i * 15 + 1), y(sector.median))
        ctx.lineTo(x(i * 15 + 14), y(sector.median))
      })
    } else if (Number.isFinite(drift.periodErrorMs)) {
      ctx.save()
      ctx.rect(left, 13, right - left, 184)
      ctx.clip()
      ctx.beginPath()
      ctx.moveTo(x(0), 105 - 92 * drift.phaseOffsetMs / span)
      const end = sweeps.at(-1).elapsedS
      ctx.lineTo(x(end), 105 - 92 * (drift.phaseOffsetMs + drift.periodErrorMs * end / periodS) / span)
      ctx.stroke()
      ctx.restore()
    }
    if (geometry) ctx.stroke()
    samples.current = hits
  }, [geometry, points, sweeps, visible, width, sectors, span, drift, periodS])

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
      <p>{geometry ? 'Sweep offset removed. Bars show sector medians and the middle 50%.' : 'Dots are burst centres. Diamonds show sweep medians and the line shows drift.'}</p>
      <canvas ref={canvas} className={styles.scatter} role="img" aria-label={title + ' in milliseconds'}
        onPointerMove={inspect} onPointerLeave={() => setHover(null)} />
      {hover && <div className={styles.readout} style={{ left: Math.max(0, Math.min(width - 200, hover.px + 8)), bottom: 245 - hover.py }}>
        <ResidualTooltip row={hover.row} geometry={geometry} />
      </div>}
    </div>
  )
}

function SweepResidualPanel({ frameData, site, referenceSite, sync, receiverClock }) {
  const [scale, setScale] = useState(50)
  const [polar, setPolar] = useState(false)
  const revisions = useRef([])
  const [reset, setReset] = useState(false)
  const [frozen, setFrozen] = useState(null)
  const live = useMemo(() => captureModel(site, sync), [
    site?.status, site?.lat, site?.lon, sync?.usable, sync?.phase_authority,
    sync?.phase_epoch_us, sync?.phase_offset_deg, sync?.prop_delay_enabled,
    sync?.effective_period_s, sync?.base_period_s, sync?.period_delta_s, sync?.period_authority,
  ])
  const latestUs = frameData?.latest_arrival_us
  const clockReset = frozen && (reset || latestUs < frozen.latestUs ||
    (frozen.epoch && frameData?.epoch && frozen.epoch !== frameData.epoch))
  const pending = useRef(null)
  const arrivalPending = useRef(null)
  useEffect(() => {
    pending.current = { model: live, captured: performance.now() }
    arrivalPending.current = { model: live, captured: performance.now() }
  }, [live])
  // How each sweep is scored: 'arrival', against the model current when it arrived, so a
  // refinement changes only later sweeps; 'reference', against one kept model; 'live', against the
  // current model, every sweep re-scored on each change.
  const [mode, setMode] = useState('arrival')
  const follow = mode === 'live'
  // The live model's revisions, each stamped on the receiver clock a second after it was
  // seen, so that a sweep is never scored against a model published after it began.
  const arrival = useRef([])
  const [arrivalVersion, setArrivalVersion] = useState(0)
  useEffect(() => {
    if (frozen || mode !== 'arrival') return
    let lastUs = null
    let lastEpoch = null
    const timer = setInterval(() => {
      const clock = receiverClock.current
      if (!clock || !Number.isFinite(clock.nowUs)) return
      if ((lastEpoch !== null && clock.epoch !== lastEpoch) || (lastUs !== null && clock.nowUs < lastUs)) {
        arrival.current = []
      }
      lastEpoch = clock.epoch
      lastUs = clock.nowUs
      const revision = arrivalPending.current
      if (!revision || !(clock.receivedAtMs > revision.captured)) return
      arrivalPending.current = null
      if (!revision.model) return
      const list = arrival.current
      list.push({ at: list.length ? clock.nowUs + 1e6 : clock.nowUs, model: revision.model })
      if (list.length > 2048) list.shift()
      setArrivalVersion(version => version + 1)
    }, 100)
    return () => clearInterval(timer)
  }, [frozen, mode, receiverClock])
  useEffect(() => {
    if (!frozen) return
    if (clockReset) {
      setReset(true)
      return
    }
    // A new phase epoch may predate the model's publication. Wait for
    // another receiver update and allow one second for delivery jitter.
    let lastUs = frozen.receiverUs
    const timer = setInterval(() => {
      const clock = receiverClock.current
      if (!clock || !Number.isFinite(clock.nowUs)) return
      if (clock.epoch !== frozen.receiverEpoch || clock.nowUs < lastUs) {
        setReset(true)
        return
      }
      lastUs = clock.nowUs
      const revision = pending.current
      if (!revision || !(clock.receivedAtMs > revision.captured)) return
      pending.current = null
      revisions.current.push({ at: Math.max(clock.nowUs + 1e6, frozen.afterUs), model: revision.model })
      if (revisions.current.length > 2048) revisions.current.shift()
    }, 100)
    return () => clearInterval(timer)
  }, [frozen, clockReset, receiverClock])
  // Keep one reference across the rolling window. Reapplying a phase
  // correction to earlier bursts translates the entire plot vertically.
  const [reference, setReference] = useState(null)
  const [previous, setPrevious] = useState(null)
  // A refined location is still the same numbered radar.
  const siteKey = site && JSON.stringify([site.label, site.source])
  const changed = previous && (
    (siteKey && siteKey !== previous.siteKey) ||
    (frameData?.epoch && previous.epoch && frameData.epoch !== previous.epoch) ||
    (Number.isFinite(latestUs) && latestUs < previous.latestUs)
  )
  const basis = frozen?.model ?? (changed || mode !== 'reference' ? live ?? reference : reference ?? live)
  const atArrival = useMemo(
    () => (!frozen && mode === 'arrival' ? modelsAtArrival(frameData?.frames ?? [], arrival.current) : null),
    // arrivalVersion stands for the revisions held in the ref.
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [frozen, mode, frameData?.frames, arrivalVersion],
  )
  const candidate = useMemo(
    () => (basis && !clockReset ? buildSweepResiduals(frameData?.frames ?? [], basis, {
      afterUs: frozen?.afterUs,
      forecasts: atArrival?.size ? atArrival : null,
    }) : null),
    [frameData?.frames, basis, frozen, clockReset, atArrival],
  )
  const available = !!candidate?.points.length && !!(live || frozen) && frameData?.frames_enabled !== false
  const retained = !available && !changed && !frozen && frameData?.frames_enabled !== false && previous
  const model = retained ? previous.model : basis
  const comparisonSite = frozen ? frozen.referenceSite : retained ? previous.referenceSite : referenceSite
  const diagnostics = retained ? previous.diagnostics : available ? candidate : null
  const frames = retained ? previous.frames : frameData?.frames
  useEffect(() => {
    if (changed || frameData?.frames_enabled === false) {
      setPrevious(null)
      setReference(null)
      arrival.current = []
      if (frozen) setReset(true)
    }
    if (available && !frozen) {
      setReference(model)
      setPrevious({ model, referenceSite, diagnostics: candidate, frames: frameData.frames, epoch: frameData.epoch, latestUs, siteKey })
    }
  }, [available, candidate, model, frozen, frameData, latestUs, siteKey, changed, referenceSite])
  const pointCount = diagnostics?.points.length ?? 0
  const canFreeze = live && available && Number.isFinite(latestUs) && latestUs > 0
  const grid = useMemo(() => pointCount ? sweepSectors(diagnostics) : null, [diagnostics, pointCount])
  const comparison = useMemo(() => frozen && !clockReset
    ? compareSweepModels(frameData?.frames ?? [], frozen, revisions.current, live)
    : null, [frozen, clockReset, frameData, live])
  const span = scale || Math.ceil(Math.max(10, ...(diagnostics?.points ?? []).map(
    p => Math.max(Math.abs(p.geometryMs), Math.abs(p.residualMs)))) / 10) * 10
  const clipped = diagnostics?.points.filter(p => Math.abs(p.residualMs) > span || Math.abs(p.geometryMs) > span).length
  const plot = { points: diagnostics?.points, sweeps: diagnostics?.sweeps, span, sectors: grid?.sectors, drift: diagnostics, periodS: model?.periodS }
  const comparisonGeometryMs = useMemo(() => {
    if (!pointCount || ![comparisonSite?.lat, comparisonSite?.lon].every(Number.isFinite)) return null
    return buildSweepResiduals(
      frames,
      { ...model, lat: comparisonSite.lat, lon: comparisonSite.lon },
      { afterUs: frozen?.afterUs },
    ).medianAbsGeometryMs
  }, [pointCount, frames, model, comparisonSite?.lat, comparisonSite?.lon, frozen?.afterUs])

  return (
    <section className={styles.panel} aria-label="Sweep residual diagnosis">
      <div className={styles.header}>
        <div>
          <h3>Sweep residual diagnosis</h3>
          <p>{frozen ? 'Frozen site, period and phase · later bursts only' : retained
            ? 'Last valid sweeps · ' + (live ? 'waiting for completed frames' : 'waiting for usable sync and site')
            : follow ? 'Current model reapplied to every sweep on every update'
              : mode === 'arrival' ? 'Each sweep as timed when it arrived · a refined period or phase changes later sweeps only'
                : 'Stable reference · new sweeps use the same site, period and phase'}</p>
        </div>
        {!frozen && <label>
          Score sweeps{' '}
          <select value={mode} onChange={e => setMode(e.target.value)}>
            <option value="arrival">As timed when they arrived</option>
            <option value="reference">Against one fixed reference</option>
            <option value="live">Against the current model</option>
          </select>
        </label>}
        {!frozen && mode === 'reference' && <button type="button" disabled={!live || !available}
          onClick={() => setReference(live)}>Update reference</button>}
        <button type="button" disabled={!frozen && !canFreeze}
          onClick={() => {
            setReset(false)
            if (frozen) {
              setReference(live)
              setPrevious(null)
              return setFrozen(null)
            }
            const clock = receiverClock.current
            const started = performance.now()
            const age = started - clock?.receivedAtMs
            if (!(age < 2000 && clock?.nowUs > 0)) return setReset(true)
            const afterUs = Math.max(latestUs, live.epochUs, clock.nowUs + age * 1000 + 1e6)
            pending.current = null
            revisions.current = [{ at: afterUs, model: live }]
            setFrozen({ model: live, latestUs, afterUs, referenceSite, started,
              epoch: frameData.epoch, receiverEpoch: clock.epoch, receiverUs: clock.nowUs })
          }}
        >
          {frozen ? 'Return to current model' : 'Freeze model for later sweeps'}
        </button>
      </div>
      {reset && !frozen && <p>Waiting for a fresh receiver timestamp. Retry when timing resumes.</p>}
      {comparison && <ModelComparison comparison={comparison} elapsed={(performance.now() - frozen.started) / 1000} />}
      {clockReset ? (
        <p>The radar or receiver timeline changed. Return to the current model before starting another check.</p>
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
            <span>{diagnostics.sweeps.length} {diagnostics.sweeps.length === 1 ? 'sweep' : 'sweeps'} · {pointCount} burst centres</span>
            {Number.isFinite(diagnostics.phaseOffsetMs) && (
              <span>Initial timing offset {diagnostics.phaseOffsetMs.toFixed(1)} ms{degSuffix(diagnostics.phaseOffsetMs, model.periodS)}</span>
            )}
            {Number.isFinite(diagnostics.periodErrorMs) && (
              <span>Timing drift {diagnostics.periodErrorMs >= 0 ? '+' : ''}{diagnostics.periodErrorMs.toFixed(2)} ms/sweep · slope MAD {diagnostics.slopeMadMs.toFixed(1)} ms/sweep</span>
            )}
            {Number.isFinite(diagnostics.medianAbsGeometryMs) && (
              <span>Median absolute geometry residual {diagnostics.medianAbsGeometryMs.toFixed(1)} ms{degSuffix(diagnostics.medianAbsGeometryMs, model.periodS)}</span>
            )}
            {Number.isFinite(comparisonGeometryMs) && (
              <span title="The same bursts measured from the radar's fitted place instead of its pin">Fitted place, same bursts {comparisonGeometryMs.toFixed(1)} ms</span>
            )}
          </div>
          <div className={styles.header}>
            <span>{grid.sectors.filter(Boolean).length}/24 sectors · {Math.floor(Math.min(...diagnostics.points.map(p => p.rangeNm)))}–{Math.ceil(Math.max(...diagnostics.points.map(p => p.rangeNm)))} NM</span>
            <label>Scale <select value={scale} onChange={e => setScale(Number(e.target.value))}>
              {[10, 50, 200, 0].map(n => <option key={n} value={n}>{n ? '±' + n + ' ms' : 'Full range'}</option>)}
            </select></label>
            <button type="button" onClick={() => setPolar(!polar)}>{polar ? 'Show bearing scatter' : 'Show polar view'}</button>
          </div>
          <p>{clipped} bursts beyond scale in either view. Values outside the scale appear at its limits.</p>
          <SweepHeatmap rows={grid.rows} limit={span} />
          <div className={styles.plots}>
            <ResidualPlot {...plot} />
            {polar ? <PolarResiduals sectors={grid.sectors} limit={span} /> : <ResidualPlot geometry {...plot} />}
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
