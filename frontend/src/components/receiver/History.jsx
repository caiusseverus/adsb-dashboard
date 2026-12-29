import { memo } from 'react'
import { ResponsiveContainer, ComposedChart, Bar, Line, XAxis, YAxis, Tooltip, Legend, CartesianGrid } from 'recharts'
import { Guard, Panel, Days, useHistory, palette, fmt, utc } from './Panels'
import { Distributions, TrafficScatter } from './Traffic'
import SignalHeatmap from '../SignalHeatmap'
import { ADSB, LINE, MLAT, TICK, TOOLTIP } from '../../utils/theme'
import { fmtDateTime } from '../../utils/format'
import s from './Receiver.module.css'
import { useUrlState } from '../../hooks/useUrlState'

const groups = {
  traffic: [
    ['Messages/s', ['msgs', 'Your receiver'], ['combined', 'All feeds']],
    ['Aircraft', ['aircraft', 'All'], ['fresh_adsb', 'ADS-B positions'], ['fresh_mlat', 'MLAT positions']],
  ],
  rf: [
    ['Signal · dBFS', ['weak', 'Weakest 10%'], ['signal', 'Typical'], ['p90', 'Strongest 10%'], ['noise', 'Noise']],
    ['Too strong · %', ['strong_pct', '−3 dBFS or more']],
  ],
  range: [
    ['Range (95%) · nm', ['range', 'Range']],
    ['Messages/s per aircraft', ['per_aircraft', 'Rate']],
  ],
  decoder: [
    ['Rejected · %', ['rejected', 'Rejected']],
    ['Dropped messages', ['drops', 'Dropped']],
  ],
}

// ADS-B and MLAT keep the colours they have everywhere else.
const SOURCE = { fresh_adsb: ADSB, fresh_mlat: MLAT, adsb_pct: ADSB, mlat_pct: MLAT, no_pos_pct: '#566475' }

const groupNames = { traffic: 'Traffic', rf: 'Signal', range: 'Range', decoder: 'Rejected and dropped' }
const recorded = (points, series) => points.some(p => series.some(([key]) => p[key] != null))

// The axis has no room for the year: "23 Dec 14:05".
const dateTime = ts => fmtDateTime(ts).replace(/ \d{4},| UTC/g, '')

export function Timeline({ readsb }) {
  const [hours, setHours] = useUrlState('timeline-hours', 24, [1, 6, 24, 168, 720])
  const [chosen, setMode] = useUrlState('timeline', 'traffic', Object.keys(groups))
  const resource = useHistory('/api/history/receiver/timeline?hours=' + hours)
  const { points = [], minutes } = resource.data || {}
  // With readsb some charts can never fill: offer only those with something in them.
  const chartsOf = key => groups[key].filter(([, ...series]) => !readsb || recorded(points, series))
  const modes = Object.keys(groups).filter(key => key === 'traffic' || chartsOf(key).length)
  const mode = modes.includes(chosen) ? chosen : 'traffic'
  const charts = chartsOf(mode)
  return <Panel title="Performance over time" resource={resource}
    subtitle={points.length ? fmt(Math.min(100, 100 * minutes / (hours * 60))) + '% recorded · UTC' : ''}
    controls={<>
      <select aria-label="Timeline metrics" value={mode} onChange={e => setMode(e.target.value)}>
        {modes.map(key => <option key={key} value={key}>{groupNames[key]}</option>)}
      </select>
      <select aria-label="Timeline period" value={hours} onChange={e => setHours(+e.target.value)}>
        {[1, 6, 24, 168, 720].map(h => <option key={h} value={h}>{h <= 24 ? h + 'h' : h / 24 + 'd'}</option>)}
      </select></>}>
    <div className={s.chartPair}>
      {!charts.length && <p className={s.empty}>No data for this period</p>}
      {charts.map(([title, ...series]) => <div key={title}>
        <h3>{title}</h3>
        {recorded(points, series) ?
          <ResponsiveContainer width="100%" height={214}>
            <ComposedChart syncId="rx-time" data={points} margin={{ top: 10, right: 18, bottom: 0, left: 0 }}>
              <CartesianGrid stroke={LINE} vertical={false} />
              <XAxis dataKey="ts" tick={TICK} minTickGap={24} tickFormatter={hours > 24 ? dateTime : utc} />
              <YAxis tick={TICK} width={48} domain={mode === 'rf' && series.length > 1 ? ['auto', 0] : [0, 'auto']}/>
              <Tooltip contentStyle={TOOLTIP} labelFormatter={fmtDateTime} />
              <Legend wrapperStyle={{fontSize: 11}}/>
              {series.filter(one => !readsb || recorded(points, [one])).map(([key, name], i) => <Line key={key} name={name} dataKey={key} stroke={SOURCE[key] ?? palette[i]}
                strokeWidth={1.7} dot={points.length <= 60 ? {r: 1} : false} isAnimationActive={false}/>)}
            </ComposedChart>
          </ResponsiveContainer> : <p className={s.empty}>No data for this period</p>}
      </div>)}
    </div>
  </Panel>
}

function CalendarChart({ kind }) {
  const [days, set] = useUrlState(kind + '-days', kind === 'position' ? 30 : 90, [30, 90, 365])
  const range = kind === 'range'
  const availability = kind === 'availability'
  const path = range ? '/api/coverage/range_trend' : '/api/history/receiver/' + (availability ? 'completeness' : 'position_decode_rate')
  const resource = useHistory(path + '?days=' + days, 300000)
  const data = resource.data || []
  const title = range ? 'Daily range · nm' : availability ? 'Reception availability' : 'Aircraft by position source'
  const subtitle = range ? 'Maximum is ADS-B only; other lines include MLAT'
    : !availability && 'Share of each day’s aircraft'
  const series = range ? [['avg_nm', 'Mean'], ['p95_nm', '95%'], ['p99_nm', '99%'], ['local_max_nm','Maximum']]
    : availability ? [['activePct', 'Receiving'], ['silent', 'No messages'], ['unknown', 'Dashboard not running']]
      : [['adsb_pct', 'ADS-B'], ['mlat_pct', 'MLAT only'], ['no_pos_pct', 'No position']]
  const byDate = new Map(data.map(row => [row.date, row]))
  const today = Date.now()
  const points = Array.from({length: days}, (_, i) => {
    const date = new Date(today - (days - 1 - i) * 86400000).toISOString().slice(0, 10)
    const d = byDate.get(date)
    if (!d) return {date}
    if (!availability || !d.elapsed || d.pct == null) return d
    return { ...d, activePct: 100 * d.active / d.elapsed, silent: 100 * (d.recorded - d.active) / d.elapsed,
      unknown: 100 * (d.elapsed - d.recorded) / d.elapsed }
  })
  return <Panel title={title} resource={resource} subtitle={subtitle}
    controls={<Days value={days} set={set} choices={[30, 90, 365]}/>}>
    <ResponsiveContainer width="100%" height={216}>
      <ComposedChart data={points} barCategoryGap={0} margin={{ right: 12, top: 12 }}>
        <CartesianGrid stroke={LINE} vertical={false}/>
        <XAxis dataKey="date" tick={TICK} minTickGap={24} tickFormatter={v => v.slice(5)}/>
        <YAxis tick={TICK} width={42} domain={[0, range ? 'auto' : 100]} unit={range ? '' : '%'}/>
        <Tooltip contentStyle={TOOLTIP} itemStyle={{ color: TOOLTIP.color }} cursor={{fill: '#ffffff10'}} formatter={v => fmt(v, 1, range ? ' nm' : '%')}
          labelFormatter={date => {
            const d = byDate.get(date)
            if (!d) return date + ' · no data'
            if (availability) return date + ' · ' + d.active + '/' + d.elapsed + ' min receiving'
            return date + (range ? ' · ' + fmt(d.count) + ' positions' : '')
          }}/>
        <Legend wrapperStyle={{fontSize: 11}} />
        {series.map(([key, label], i) => range
          ? <Line key={key} name={label} dataKey={key} stroke={palette[i]} dot={{r: 1.5}} isAnimationActive={false}/>
          : <Bar key={key} stackId="share" name={label} dataKey={key} isAnimationActive={false}
              fill={SOURCE[key] ?? ['#57cbbb','#f3b154','#374452'][i]}/>)}
      </ComposedChart>
    </ResponsiveContainer>
  </Panel>
}

export function Daily() {
  return <div className={s.daily}>{['availability','position','range'].map(kind => <Guard name={kind} key={kind}><CalendarChart kind={kind}/></Guard>)}</div>
}

const StaticDetails = memo(function StaticDetails() {
  return <><Guard name="distributions"><Distributions/></Guard><Guard name="signal history"><SignalHeatmap/></Guard></>
})

export function Diagnostics({ snapshot }) {
  return <>
    <Guard name="traffic scatter"><TrafficScatter receiver={snapshot?.receiver}/></Guard>
    <StaticDetails/>
  </>
}
