import { memo, useState } from 'react'
import { ResponsiveContainer, ComposedChart, CartesianGrid, XAxis, YAxis, Line, Scatter, Cell, Tooltip, Legend } from 'recharts'
import { Days, Panel, fmt, palette, useHistory } from './Panels'
import PlotList from '../PlotList'
import s from './Receiver.module.css'
import { useUrlState } from '../../hooks/useUrlState'
import { SECTORS, sectorLabel } from '../../utils/coverageAnalysis'
import { Keys, Ramp, signalColour, signalRamp } from './Colours'
import { INSET, LINE, LINE_STRONG, TEXT_MUTED, TEXT_SOFT, TICK, TOOLTIP } from '../../utils/theme'

const UNKNOWN = '#8695a7'
const rateColour = rate => rate == null ? UNKNOWN : 'hsl(' + Math.min(165, rate * 8.25) + ',78%,62%)'
const ageColour = age => 'hsl(' + Math.max(0, 156 - age * 11) + ',80%,60%)'
const rateRamp = { stops: [0, 5, 10, 15, 20].map(rateColour), from: '0', to: '20 messages/s' }
const ageRamp = { stops: [0, 4, 7, 11, 15].map(ageColour), from: '0', to: '15 s old' }
const wtc = { L: '#53d392', M: '#69adff', H: '#edb953', J: '#fc837d' }
function pointColour(ac, mode) {
  if (mode === 'wtc') return wtc[ac.wtc] || UNKNOWN
  if (mode === 'source') return ac.mlat ? palette[3] : palette[0]
  if (mode === 'rate') return rateColour(ac.local_rate)
  if (mode === 'age') return ageColour(ac.last_pos_age)
  return signalColour(ac.signal)
}

export function Aircraft({ readsb, aircraft = [], fresh = 15, onSelect, antenna = 0 }) {
  const [mode, setMode] = useUrlState('fixes', 'signal', ['signal', 'age', 'rate', 'source', 'wtc'])
  const [mlat, include] = useUrlState('fixes-mlat', false)
  const points = aircraft.filter(a => a.range_nm != null && a.altitude != null && (mlat || !a.mlat)
    && a.last_pos_age != null && a.last_pos_age <= fresh
    // Short of memory, the server leaves this age out, but still clears an altitude that is too old.
    && (a.last_alt_age == null || a.last_alt_age <= fresh))
  const distance = Math.max(50, ...points.map(a => a.range_nm))
  const horizon = Array.from({ length: Math.ceil(distance / 5) + 1 }, (_, i) => ({
    range_nm: i * 5, horizon: Math.round(Math.max(0, i * 5 / 1.23 - Math.sqrt(Math.max(antenna, 0))) ** 2),
  }))
  return <Panel title="Range vs altitude" subtitle={points.length + ' aircraft · select one for details'}
    controls={<>
      <label><input type="checkbox" checked={mlat} onChange={e => include(e.target.checked)}/> MLAT</label>
      <select aria-label="Colour aircraft by" value={mode} onChange={e => setMode(e.target.value)}>
        <option value="signal">Signal</option><option value="age">Position age</option>
        {!readsb && <option value="rate">Message rate</option>}<option value="source">Source</option><option value="wtc">Weight</option>
      </select>
    </>}>
    {points.length ? <ResponsiveContainer width="100%" height={300}>
      <ComposedChart margin={{ top: 12, right: 16, bottom: 6 }}>
        <CartesianGrid stroke={LINE} />
        <XAxis dataKey="range_nm" type="number" unit=" nm" tick={TICK}/>
        <YAxis type="number" tickFormatter={v => v / 1000 + 'k ft'} tick={TICK}/>
        <Tooltip content={({payload}) => {
          const a = payload?.find(p => p.payload?.icao)?.payload
          return a && <div style={{...TOOLTIP,padding:8}}>{a.callsign || a.icao} · {a.mlat ? 'MLAT' : 'ADS-B'}<br/>
            {fmt(a.range_nm,1,' nm')} · {fmt(a.altitude,0,' ft')} · {fmt(a.signal,1,' dBFS')} · {fmt(a.last_pos_age,1,' s')} · {fmt(a.local_rate,1,' messages/s')}</div>
        }}/>
        <Line data={horizon} dataKey="horizon" stroke={TEXT_MUTED} dot={false} strokeDasharray="4 4" isAnimationActive={false}/>
        <Scatter data={points} dataKey="altitude" isAnimationActive={false} cursor="pointer"
          onClick={p => onSelect?.(p.payload.icao)}>
          {points.map(a => <Cell key={a.icao} fill={pointColour(a,mode)} />)}
        </Scatter>
      </ComposedChart>
    </ResponsiveContainer> : <p className={s.empty}>No aircraft positions</p>}
    {mode === 'source' ? <Keys items={[[palette[0], 'ADS-B'], [palette[3], 'MLAT']]}/>
      : mode === 'wtc' ? <Keys items={[[wtc.L, 'Light'], [wtc.M, 'Medium'], [wtc.H, 'Heavy'], [wtc.J, 'Super'], [UNKNOWN, 'Unknown']]}/>
        : <Ramp {...(mode === 'signal' ? signalRamp : mode === 'rate' ? rateRamp : ageRamp)}/>}
    {onSelect && <PlotList label="Aircraft in the plot" onSelect={onSelect} items={[...points].sort((a, b) => b.range_nm - a.range_nm).map(a => ({
      id: a.icao, text: a.callsign || a.icao, detail: fmt(a.range_nm, 0, ' nm') + ' · ' + fmt(a.altitude, 0, ' ft') }))} />}
    <p>Dashed: radio horizon for a receiver at {fmt(antenna)} ft</p>
  </Panel>
}

function Polar({ cells, max, label }) {
  const [hover, set] = useState(null)
  return <>
    <svg className={s.polar} viewBox="-150 -150 300 300" aria-label={label} role="img" onMouseLeave={() => set(null)}>
      {cells.map(({angle,width,inner,outer,colour,text}, i) =>
        <path key={i} d={arcPath(0,0,inner * 120 / max,outer * 120 / max,angle,angle + width)}
          fill={colour} stroke={INSET} strokeWidth=".35" onPointerEnter={() => set(text)} onClick={() => set(text)}><title>{text}</title></path>)}
      {[1,2,3,4].map(i => <g key={i} pointerEvents="none">
        <circle r={i * 30} stroke="#92abc250" fill="none"/>
        <text y={-i * 30 + 4} x={2} fill={TEXT_SOFT} fontSize="8">{Math.round(max * i / 4)}</text>
      </g>)}
      {['N','NE','E','SE','S','SW','W','NW'].map((d,i) => <text key={d} textAnchor="middle" fill={TEXT_SOFT} fontSize="10"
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
  // Until some direction has enough earlier days, show the range itself instead of a grey disc.
  const noHistory = mode === 'change' && rows.length > 0 && rows.every(d => d.change == null)
  const plain = mode === 'reach' || noHistory
  const cells = density ? bins.map(b => ({
    angle: b.b * 360/data.sectors, width: 360/data.sectors, inner: b.r * data.band_nm, outer: (b.r+1)*data.band_nm,
    colour: binColour(Math.sqrt(b.count), Math.sqrt(peak)),
    text: sectorLabel(b.b, data.sectors) + ' · ' + b.r*data.band_nm + '–' + (b.r+1)*data.band_nm + ' nm · ' + fmt(b.count) + ' positions',
  })) : rows.map(d => ({
    angle:d.bearing, width:360 / SECTORS, inner:0, outer:d.p95 ?? d.baseline ?? 0,
    colour: plain ? d.p95 == null ? LINE_STRONG : '#317dd4' : d.change == null ? LINE_STRONG
      : Math.abs(d.change) < 5 ? '#67819e' : d.change > 0 ? '#3cc6a6' : '#f79166',
    text: sectorLabel(d.bearing / 10) + ' · ' + fmt(d.p95,0,' nm') + ' in the last 24 h' +
      (d.baseline == null ? '' : ' · usual ' + fmt(d.baseline,0,' nm')) +
      (d.change == null ? '' : ' · ' + (d.change > 0 ? '+' : '') + fmt(d.change,0,' nm')),
  }))
  return <Panel title="Directional coverage" resource={resource}
    subtitle={historical ? 'Includes MLAT' : 'Range in the last 24 hours compared with the past 30 days'}
    controls={<>
      <select aria-label="Coverage view" value={mode} onChange={e => setMode(e.target.value)}>
        <option value="change">Change</option><option value="reach">Range, last 24 h</option>
        <option value="density">Traffic</option><option value="bearings">Range by bearing</option>
      </select>
      {historical ? <Days value={days} set={setDays}/> :
        <select aria-label="Altitude band" value={band} onChange={e => setBand(e.target.value)}>
          <option value="all">All heights</option><option value="low">Below 10,000 ft</option><option value="high">25,000 ft and above</option>
        </select>}
    </>}>
    {bearings ? <ResponsiveContainer width="100%" height={315}>
      <ComposedChart data={rows}>
        <CartesianGrid stroke={LINE}/>
        <XAxis dataKey="bearing" type="number" domain={[0,360]} ticks={[0,90,180,270,360]} unit="°" tick={TICK}/>
        <YAxis unit=" nm" tick={TICK}/>
        <Tooltip contentStyle={TOOLTIP} labelFormatter={(a,p) => sectorLabel(a / 10) + ' · ' + fmt(p[0]?.payload.count) + ' positions'}/>
        {['p50','p90','p95'].map((key,i) => <Line key={key} name={{ p50: 'Typical', p90: '90%', p95: '95%' }[key]} dataKey={key} stroke={palette[i]} dot={false} isAnimationActive={false}/>)}
        <Legend/>
      </ComposedChart>
    </ResponsiveContainer> : <>
      <Polar key={mode + band + days} cells={cells} max={max} label="Select a direction for details"/>
      {density ? <Ramp stops={[0.05, 0.5, 1].map(t => binColour(t, 1))} from="0" to={fmt(peak) + ' positions'}/>
        : <Keys items={plain ? [['#317dd4', 'Last 24 h'], [LINE_STRONG, 'Usual (no data in the last 24 h)']]
          : [['#3cc6a6', 'Further'], ['#67819e', 'Same'], ['#f79166', 'Shorter'], [LINE_STRONG, 'Not enough data']]}/>}
      {noHistory && <p>Needs 3 days of history to show changes. Until then this is the range itself.</p>}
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
