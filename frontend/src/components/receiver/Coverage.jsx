import { memo, useState } from 'react'
import { ResponsiveContainer, ComposedChart, CartesianGrid, XAxis, YAxis, Line, Scatter, Cell, Tooltip, Legend } from 'recharts'
import { Days, Panel, fmt, palette, tick, tip, useHistory } from './Panels'
import s from './Receiver.module.css'
import { useUrlState } from '../../hooks/useUrlState'

export function signalColour(level) {
  return level == null ? '#718093' : 'hsl(' + Math.min(165, Math.max(0, (level + 40) * 4.7)) + ',78%,62%)'
}

const wtc = { L: '#53d392', M: '#69adff', H: '#edb953', J: '#fc837d' }
function pointColour(ac, mode) {
  if (mode === 'wtc') return wtc[ac.wtc] || '#8695a7'
  if (mode === 'source') return ac.mlat ? palette[3] : palette[0]
  if (mode === 'rate') return ac.local_rate == null ? '#8695a7' : 'hsl(' + Math.min(165, ac.local_rate * 8.25) + ',78%,62%)'
  if (mode === 'age') return 'hsl(' + Math.max(0, 156 - ac.last_pos_age * 11) + ',80%,60%)'
  return signalColour(ac.signal)
}

export function Aircraft({ aircraft = [], fresh = 15, onSelect, antenna = 0 }) {
  const [mode, setMode] = useUrlState('fixes', 'signal', ['signal', 'age', 'rate', 'source', 'wtc'])
  const [mlat, include] = useUrlState('fixes-mlat', false)
  const points = aircraft.filter(a => a.range_nm != null && a.altitude != null && (mlat || !a.mlat)
    && a.last_pos_age != null && a.last_pos_age <= fresh && a.last_alt_age != null && a.last_alt_age <= fresh)
  const distance = Math.max(50, ...points.map(a => a.range_nm))
  const horizon = Array.from({ length: Math.ceil(distance / 5) + 1 }, (_, i) => ({
    range_nm: i * 5, horizon: Math.round(Math.max(0, i * 5 / 1.23 - Math.sqrt(Math.max(antenna, 0))) ** 2),
  }))
  return <Panel title="Range vs altitude" subtitle={'Fresh fixes · ' + points.length + ' aircraft · select a dot for details'}
    controls={<>
      <label><input type="checkbox" checked={mlat} onChange={e => include(e.target.checked)}/> MLAT</label>
      <select aria-label="Colour aircraft by" value={mode} onChange={e => setMode(e.target.value)}>
        <option value="signal">Signal</option><option value="age">Fix age</option>
        <option value="rate">Local rate</option><option value="source">Source</option><option value="wtc">Weight class</option>
      </select>
    </>}>
    {points.length ? <ResponsiveContainer width="100%" height={300}>
      <ComposedChart margin={{ top: 12, right: 16, bottom: 6 }}>
        <CartesianGrid stroke="#283440" />
        <XAxis dataKey="range_nm" type="number" unit=" nm" tick={tick}/>
        <YAxis type="number" tickFormatter={v => v / 1000 + 'k ft'} tick={tick}/>
        <Tooltip content={({payload}) => {
          const a = payload?.find(p => p.payload?.icao)?.payload
          return a && <div style={{...tip,padding:8}}>{a.callsign || a.icao} · {a.mlat ? 'MLAT' : 'ADS-B'}<br/>
            {fmt(a.range_nm,1,' nm')} · {fmt(a.altitude,0,' ft')} · {fmt(a.signal,1,' dBFS')} · {fmt(a.last_pos_age,1,' s')} · {fmt(a.local_rate,1,' msg/s')}</div>
        }}/>
        <Line data={horizon} dataKey="horizon" stroke="#8497ab" dot={false} strokeDasharray="4 4" isAnimationActive={false}/>
        <Scatter data={points} dataKey="altitude" isAnimationActive={false} cursor="pointer"
          onClick={p => onSelect?.(p.payload.icao)}>
          {points.map(a => <Cell key={a.icao} fill={pointColour(a,mode)} />)}
        </Scatter>
      </ComposedChart>
    </ResponsiveContainer> : <p className={s.empty}>No fresh positions with altitude and range</p>}
    <p>{mode === 'rate' ? 'Red to teal · 0–20 local msg/s since first seen' : mode === 'signal' ? 'Red → gold → teal · −40 to −5 dBFS' : mode === 'age' ? 'Teal → red · newest to oldest' :
      mode === 'source' ? 'Teal ADS-B · purple MLAT' : 'Green light · blue medium · gold heavy · red super'} · grey unknown</p>
    <p>Dashed line · approximate radio horizon at {fmt(antenna)} ft receiver altitude</p>
  </Panel>
}

function Polar({ cells, max, label }) {
  const [hover, set] = useState(null)
  return <>
    <svg className={s.polar} viewBox="-150 -150 300 300" aria-label={label} role="img" onMouseLeave={() => set(null)}>
      {cells.map(({angle,width,inner,outer,colour,text}, i) =>
        <path key={i} d={arcPath(0,0,inner * 120 / max,outer * 120 / max,angle,angle + width)}
          fill={colour} stroke="#111822" strokeWidth=".35" onPointerEnter={() => set(text)}><title>{text}</title></path>)}
      {[1,2,3,4].map(i => <g key={i} pointerEvents="none">
        <circle r={i * 30} stroke="#92abc250" fill="none"/>
        <text y={-i * 30 + 4} x={2} fill="#d0dbe9" fontSize="8">{Math.round(max * i / 4)}</text>
      </g>)}
      {['N','NE','E','SE','S','SW','W','NW'].map((d,i) => <text key={d} textAnchor="middle" fill="#bdccdb" fontSize="10"
        x={Math.sin(i*Math.PI/4)*134} y={3-Math.cos(i*Math.PI/4)*134}>{d}</text>)}
    </svg>
    <p className={s.hover}>{hover || label}</p>
  </>
}

export const Coverage = memo(function Coverage() {
  const [mode, setMode] = useUrlState('directions', 'change', ['change', 'reach', 'density', 'bearings'])
  const [band, setBand] = useUrlState('directions-band', 'all', ['all', 'low', 'high'])
  const [days, setDays] = useUrlState('directions-days', 30, [7, 14, 30, 90])
  const density = mode === 'density'
  const bearings = mode === 'bearings'
  const historical = density || bearings
  const resource = useHistory(historical
    ? '/api/coverage/' + (density ? 'polar_bins?sectors=32&' : 'range_percentiles?') + 'days=' + days
    : '/api/history/receiver/directions?band=' + band, 300000)
  const data = resource.data
  const bins = data?.bins || []
  const rows = Array.isArray(data) ? data : []
  const peak = Math.max(1,...bins.map(b => b.count))
  const max = data?.max_range || Math.ceil(Math.max(50,...rows.flatMap(r => [r.p95, r.baseline])) / 50) * 50
  const cells = density ? bins.map(b => ({
    angle: b.b * 360/data.sectors, width: 360/data.sectors, inner: b.r * data.band_nm, outer: (b.r+1)*data.band_nm,
    colour: binColour(Math.sqrt(b.count), Math.sqrt(peak)),
    text: Math.round(b.b*360/data.sectors) + '° · ' + b.r*data.band_nm + '–' + (b.r+1)*data.band_nm + ' nm · ' + fmt(b.count) + ' samples',
  })) : rows.map(d => ({
    angle:d.bearing, width:10, inner:0, outer:d.p95 ?? d.baseline ?? 0,
    colour: mode === 'reach' ? d.p95 == null ? '#384350' : '#317dd4' : d.change == null ? '#384350'
      : Math.abs(d.change) < 5 ? '#67819e' : d.change > 0 ? '#3cc6a6' : '#f79166',
    text: d.bearing + '° · ' + fmt(d.p95,1,' nm') + ' today (' + fmt(d.count) + ') · ' + fmt(d.baseline,1,' nm') +
      ' median (' + d.days + ' days) · Δ ' + fmt(d.change,1,' nm'),
  }))
  return <Panel title="Directional coverage" resource={resource}
    subtitle={historical ? 'All sources · includes MLAT' : 'Local P95 today vs median daily P95 over the previous 30 UTC days'}
    controls={<>
      <select aria-label="Coverage view" value={mode} onChange={e => setMode(e.target.value)}>
        <option value="change">Change</option><option value="reach">Reach</option>
        <option value="density">Traffic density</option><option value="bearings">Percentiles</option>
      </select>
      {historical ? <Days value={days} set={setDays}/> :
        <select aria-label="Altitude band" value={band} onChange={e => setBand(e.target.value)}>
          <option value="all">All heights</option><option value="low">Below 10k ft</option><option value="high">25k ft and up</option>
        </select>}
    </>}>
    {bearings ? <ResponsiveContainer width="100%" height={315}>
      <ComposedChart data={rows}>
        <CartesianGrid stroke="#283440"/>
        <XAxis dataKey="bearing" type="number" domain={[0,360]} ticks={[0,90,180,270,360]} unit="°" tick={tick}/>
        <YAxis unit=" nm" tick={tick}/>
        <Tooltip contentStyle={tip} labelFormatter={(a,p) => a + '° · ' + fmt(p[0]?.payload.count) + ' samples'}/>
        {['p50','p90','p95'].map((key,i) => <Line key={key} dataKey={key} stroke={palette[i]} dot={false} isAnimationActive={false}/>)}
        <Legend/>
      </ComposedChart>
    </ResponsiveContainer> : <>
      <Polar key={mode + band + days} cells={cells} max={max} label="Hover over a sector for range and sample counts"/>
      <p>{density ? 'Light blue means more observations · capped at the P95 range band'
        : mode === 'change' ? 'Teal +5 nm or more · orange −5 nm or less · slate within 5 nm · grey insufficient data'
          : 'Blue shows today’s P95 · grey shows the reference where today has no data'}</p>
      {!density && <p>Changes require 20 samples per sector today and 3 prior days with 20+ each. Traffic affects reach.</p>}
    </>}
  </Panel>
})
function arcPath(cx, cy, r1, r2, aDeg1, aDeg2) {
  const a1 = (aDeg1 - 90) * Math.PI / 180
  const a2 = (aDeg2 - 90) * Math.PI / 180
  const c1 = Math.cos(a1), s1 = Math.sin(a1)
  const c2 = Math.cos(a2), s2 = Math.sin(a2)
  const large = (aDeg2 - aDeg1) > 180 ? 1 : 0
  if (r1 < 0.5) {
    return `M ${cx} ${cy} L ${cx + r2*c1} ${cy + r2*s1} A ${r2} ${r2} 0 ${large} 1 ${cx + r2*c2} ${cy + r2*s2} Z`
  }
  return [
    `M ${cx + r1*c1} ${cy + r1*s1}`,
    `A ${r1} ${r1} 0 ${large} 1 ${cx + r1*c2} ${cy + r1*s2}`,
    `L ${cx + r2*c2} ${cy + r2*s2}`,
    `A ${r2} ${r2} 0 ${large} 0 ${cx + r2*c1} ${cy + r2*s1}`,
    'Z',
  ].join(' ')
}

function binColour(count, maxCount) {
  if (!count || !maxCount) return 'transparent'
  const t = count / maxCount
  return `hsl(210,80%,${Math.round(10 + t * 65)}%)`
}
