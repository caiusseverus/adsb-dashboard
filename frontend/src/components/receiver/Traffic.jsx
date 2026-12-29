import { memo, useEffect, useState, useMemo } from 'react'
import { Days, Panel, useHistory, fmt } from './Panels'
import { Ramp, signalColour, signalRamp } from './Colours'
import s from './Receiver.module.css'
import { useUrlState } from '../../hooks/useUrlState'
import { useWidth } from '../../hooks/useWidth'
import { prepareCanvas } from '../../utils/canvas'
import { LINE, RAISED, TEXT_MUTED } from '../../utils/theme'

const Cloud = memo(function Cloud({ points, age, xMax, yMax }) {
  const [ref, width] = useWidth()
  const [hover, show] = useState(null)
  useEffect(() => {
    if (!width) return
    const ctx = prepareCanvas(ref.current, width, ref.current.clientHeight)
    ctx.scale(width / 1000, ref.current.clientHeight / 300)
    const bins = new Map()
    ctx.globalAlpha = 0.55
    for (const p of points) {
      const x = p.ac / xMax * 994
      const y = 294 - p.msgs / yMax * 294
      ctx.fillStyle = age ? 'hsl(' + (210 - 185 * (p.ts - points[0].ts) / Math.max(1, points.at(-1).ts - points[0].ts)) + ',80%,65%)' : signalColour(p.signal)
      ctx.fillRect(x,y,5,5)
      const bin = Math.floor(x / 25)
      if (!bins.has(bin)) bins.set(bin, [])
      bins.get(bin).push(y)
    }
    ctx.globalAlpha = 1
    ctx.beginPath()
    for (const [i, values] of [...bins].sort(([a],[b]) => a - b)) {
      values.sort((a,b) => a - b)
      if (values.length < 4) continue
      const y = p => values[Math.floor(values.length * p)]
      ctx.fillStyle = '#a1c6ff22'
      ctx.fillRect(i*25,y(0.1),25,y(0.9)-y(0.1))
      ctx.lineTo(i*25 + 12,y(0.5))
    }
    ctx.strokeStyle = 'white'
    ctx.lineWidth = 1.6
    ctx.stroke()
  }, [ref,width,points,age,xMax,yMax])
  function find(e) {
    const rect = ref.current.getBoundingClientRect()
    const x = (e.clientX-rect.left)/rect.width
    const y = (e.clientY-rect.top)/rect.height
    let best = null, radius = 15 ** 2
    for (const p of points) {
      const d = ((p.ac/xMax * .994 - x)*rect.width)**2 + ((.98 - p.msgs/yMax * .98 - y)*rect.height)**2
      if (d < radius) { radius = d; best = p }
    }
    show(best)
  }
  return <>
    <canvas ref={ref} onPointerMove={find} onPointerLeave={() => show(null)}
      aria-label="Messages per second by tracked aircraft"/>
    <p>{hover ? new Date(hover.ts*1000).toISOString().slice(0,16).replace('T',' ') + ' UTC · ' +
      hover.ac + ' aircraft · ' + fmt(hover.msgs,1,' msg/s') + ' · ' + fmt(hover.signal,1,' dBFS') :
      'White line: typical rate'}</p>
  </>
})

export function TrafficScatter({ receiver }) {
  const [days, set] = useUrlState('scatter-days', 1, [1, 3, 7, 14, 30])
  const [combined, useCombined] = useUrlState('scatter-combined', false)
  const readsb = receiver?.mode === 'readsb'
  const legacy = combined || readsb
  const [age, byAge] = useUrlState('scatter-age', false)
  const q = useHistory('/api/history/receiver/' + (legacy ? 'scatter' : 'traffic') + '?days=' + days)
  const points = useMemo(() => (q.data || []).map(p => ({...p, msgs: p.msgs / (legacy ? 60 : 1)})), [q.data,legacy])
  const [xMax,yMax] = useMemo(() => points.reduce(([x,y],p) =>
    [Math.max(x, Math.ceil(p.ac/10)*10), Math.max(y, Math.ceil(p.msgs/100)*100)], [10,100]), [points])
  const rate = receiver?.window_s && receiver.local_input != null ? receiver.local_input / receiver.window_s : null
  const current = !legacy && rate != null && receiver.tracked != null
  return <Panel title="Messages by aircraft count" resource={q}
    controls={<>
      {!readsb && <select aria-label="Traffic source" value={+legacy} onChange={e => useCombined(Boolean(+e.target.value))}>
        <option value="0">Your receiver</option><option value="1">All feeds</option>
      </select>}
      <select aria-label="Dot colour" value={+age} onChange={e => byAge(Boolean(+e.target.value))}>
        <option value="0">Colour: Signal</option><option value="1">Colour: Time</option>
      </select>
      <Days value={days} set={set} choices={[1,3,7,14,30]}/>
    </>}>
    {age ? <Ramp stops={[0, .25, .5, .75, 1].map(t => 'hsl(' + (210 - 185 * t) + ',80%,65%)')} from="Oldest" to="Newest"/>
      : <Ramp {...signalRamp}/>}
    <div className={s.cloud}>
      <Cloud points={points} age={age} xMax={xMax} yMax={yMax}/>
      {current && rate <= yMax && receiver.tracked <= xMax &&
        <i title="Live" style={{left: receiver.tracked/xMax*99.4+'%', top: (1-rate/yMax)*98+'%'}}/>}
    </div>
    <div className={s.foot}><span>Across: 0 to {xMax} aircraft</span><span>Up: 0 to {fmt(yMax)} messages/s</span>
      {current && <span>Now: {receiver.tracked} aircraft, {fmt(rate)} messages/s</span>}</div>
  </Panel>
}

export function Distributions() {
  const q = useHistory('/api/history/receiver/distributions', 300000)
  return <Panel title="Spread by period" resource={q}
    subtitle="Line: median · dot: mean · box: middle half · whiskers: 5–95%">
    <div className={s.boxes}>
      {[['msgs','Messages/s'],['aircraft','Aircraft'],['range','Range · nm'],['signal','Mean signal · dBFS']].map(([key,label]) =>
        <div key={key}><h3>{label}</h3>
          <BoxPlotSVG data={q.data?.[key]} minZero={key !== 'signal'} formatVal={v => fmt(v,1)}/>
        </div>)}
    </div>
  </Panel>
}
const BP_WINDOWS = ['1d', '7d', '30d', '365d']
const BP_W = 300, BP_H = 160
const BP_ML = 50, BP_MR = 12, BP_MT = 14, BP_MB = 28
const BP_PLOT_W = BP_W - BP_ML - BP_MR
const BP_PLOT_H = BP_H - BP_MT - BP_MB
const BP_COL_W  = BP_PLOT_W / BP_WINDOWS.length
const BP_BOX_H  = BP_COL_W * 0.22

// Returns nice rounded tick values between lo and hi (1/2/5 × power-of-10 steps)
function niceTicks(lo, hi) {
  const rawStep = (hi - lo) / 4
  const mag = Math.pow(10, Math.floor(Math.log10(rawStep || 1)))
  const norm = rawStep / mag
  const step = norm <= 1.5 ? mag : norm <= 3.5 ? 2 * mag : norm <= 7.5 ? 5 * mag : 10 * mag
  const ticks = []
  for (let t = Math.ceil(lo / step) * step; t <= hi + step * 0.01; t += step) ticks.push(t)
  return ticks
}

function BoxPlotSVG({ data, formatVal, minZero = true }) {
  const allVals = BP_WINDOWS.flatMap(w => {
    const d = data?.[w]
    return d ? [d.p5, d.p95].filter(v => v != null) : []
  })
  if (!allVals.length) return <div className={s.empty}>No data yet</div>

  const lo = Math.min(...allVals), hi = Math.max(...allVals)
  const pad = (hi - lo) * 0.15 || 1
  const yLo = (minZero ? Math.max(0, lo - pad) : lo - pad), yHi = hi + pad
  const sy = v => BP_MT + BP_PLOT_H - ((v - yLo) / (yHi - yLo)) * BP_PLOT_H
  const ticks = niceTicks(yLo, yHi)

  return (
    <svg viewBox={`0 0 ${BP_W} ${BP_H}`} style={{ width: '100%', height: BP_H }}>
      {ticks.map((t, i) => (
        <g key={i}>
          <line x1={BP_ML} x2={BP_ML + BP_PLOT_W} y1={sy(t)} y2={sy(t)} stroke={LINE} strokeWidth={1} />
          <text x={BP_ML - 5} y={sy(t)} fill={TEXT_MUTED} fontSize={9} textAnchor="end" dominantBaseline="middle">
            {formatVal(t)}
          </text>
        </g>
      ))}
      {BP_WINDOWS.map((w, i) => {
        const d = data?.[w]
        const cx = BP_ML + (i + 0.5) * BP_COL_W
        if (!d || d.p50 == null) return (
          <text key={w} x={cx} y={BP_MT + BP_PLOT_H / 2} fill={TEXT_MUTED} fontSize={10}
            textAnchor="middle" dominantBaseline="middle">—</text>
        )
        const x1 = cx - BP_BOX_H, x2 = cx + BP_BOX_H
        const cap1 = cx - BP_BOX_H * 0.5, cap2 = cx + BP_BOX_H * 0.5
        return (
          <g key={w}>
            {/* Whiskers p5–p25 and p75–p95 */}
            <line x1={cx} x2={cx} y1={sy(d.p5)}  y2={sy(d.p25)} stroke={TEXT_MUTED} strokeWidth={1.5} />
            <line x1={cap1} x2={cap2} y1={sy(d.p5)}  y2={sy(d.p5)}  stroke={TEXT_MUTED} strokeWidth={1} />
            <line x1={cx} x2={cx} y1={sy(d.p75)} y2={sy(d.p95)} stroke={TEXT_MUTED} strokeWidth={1.5} />
            <line x1={cap1} x2={cap2} y1={sy(d.p95)} y2={sy(d.p95)} stroke={TEXT_MUTED} strokeWidth={1} />
            {/* IQR box p25–p75 */}
            <rect x={x1} y={sy(d.p75)} width={BP_BOX_H * 2}
              height={Math.max(1, sy(d.p25) - sy(d.p75))}
              fill={RAISED} stroke="#388bfd" strokeWidth={1.5} rx={2} />
            {/* Median */}
            <line x1={x1} x2={x2} y1={sy(d.p50)} y2={sy(d.p50)} stroke="#388bfd" strokeWidth={2.5} />
            {/* Mean dot */}
            {d.mean != null && <circle cx={cx} cy={sy(d.mean)} r={3} fill="#d29922" />}
            {/* Window label */}
            <text x={cx} y={BP_H - 6} fill="var(--text-muted)" fontSize={11} textAnchor="middle">{w}</text>
          </g>
        )
      })}
    </svg>
  )
}
