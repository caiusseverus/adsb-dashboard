import { memo } from 'react'
import { ResponsiveContainer, ComposedChart, Bar, Line, XAxis, YAxis, Tooltip, Legend, CartesianGrid } from 'recharts'
import { Guard, Panel, Days, useHistory, tick, palette, tip, fmt, utc } from './Panels'
import { Distributions, TrafficScatter } from './Traffic'
import SignalHeatmap from '../SignalHeatmap'
import s from './Receiver.module.css'
import { useUrlState } from '../../hooks/useUrlState'

const groups = {
  traffic: [
    ['Throughput · messages/s', ['msgs', 'Local'], ['combined', 'Combined feed']],
    ['Aircraft', ['aircraft', 'Tracked'], ['fresh_adsb', 'Fresh ADS-B'], ['fresh_mlat', 'Fresh MLAT']],
  ],
  rf: [
    ['Signal · dBFS', ['weak', 'P10'], ['signal', 'Median'], ['p90', 'P90'], ['noise', 'Noise']],
    ['Strong signals · %', ['strong_pct', 'At least −3 dBFS']],
  ],
  range: [
    ['P95 ADS-B range · nm', ['range', 'Fresh fixes']],
    ['Messages/s per aircraft', ['per_aircraft', 'Local rate per tracked aircraft']],
  ],
  decoder: [
    ['Rejected · %', ['rejected', 'Local rejects']],
    ['Queue drops', ['drops', 'Drops in interval']],
  ],
}

const dateTime = ts => new Date(ts * 1000).toISOString().slice(5, 16).replace('T', ' ')

export function Timeline() {
  const [hours, setHours] = useUrlState('timeline-hours', 24, [1, 6, 24, 168, 720])
  const [mode, setMode] = useUrlState('timeline', 'traffic', Object.keys(groups))
  const resource = useHistory('/api/history/receiver/timeline?hours=' + hours)
  const { points = [], minutes, step } = resource.data || {}
  return <Panel title="Performance over time" resource={resource}
    subtitle={points.length ? fmt(minutes) + ' of ' + fmt(hours * 60) + ' minutes recorded · ' + step / 60 + ' min intervals · UTC' : ''}
    controls={<>
      <select aria-label="Timeline metrics" value={mode} onChange={e => setMode(e.target.value)}>
        <option value="traffic">Traffic</option><option value="rf">RF quality</option>
        <option value="range">Reach & efficiency</option><option value="decoder">Decoder</option>
      </select>
      <select aria-label="Timeline period" value={hours} onChange={e => setHours(+e.target.value)}>
        {[1, 6, 24, 168, 720].map(h => <option key={h} value={h}>{h <= 24 ? h + 'h' : h / 24 + 'd'}</option>)}
      </select></>}>
    <div className={s.chartPair}>
      {groups[mode].map(([title, ...series]) => <div key={title}>
        <h3>{title}</h3>
        {points.some(p => series.some(([key]) => p[key] != null)) ?
          <ResponsiveContainer width="100%" height={214}>
            <ComposedChart syncId="rx-time" data={points} margin={{ top: 10, right: 18, bottom: 0, left: 0 }}>
              <CartesianGrid stroke="#283440" vertical={false} />
              <XAxis dataKey="ts" tick={tick} minTickGap={24} tickFormatter={hours > 24 ? dateTime : utc} />
              <YAxis tick={tick} width={48} domain={mode === 'rf' && series.length > 1 ? ['auto', 0] : [0, 'auto']}/>
              <Tooltip contentStyle={tip} labelFormatter={ts => dateTime(ts) + ' UTC'} />
              <Legend wrapperStyle={{fontSize: 11}}/>
              {series.map(([key, name], i) => <Line key={key} name={name} dataKey={key} stroke={palette[i]}
                strokeWidth={1.7} dot={points.length <= 60 ? {r: 1} : false} isAnimationActive={false}/>)}
            </ComposedChart>
          </ResponsiveContainer> : <p className={s.empty}>Waiting for local minute statistics</p>}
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
  const subtitle = range ? 'Mean and percentiles include MLAT · local maximum excludes MLAT and readings beyond the configured range'
    : availability ? 'Elapsed UTC minutes · older records combine feeds'
      : 'Unique aircraft per day · ADS-B takes precedence over MLAT'
  const series = range ? [['avg_nm', 'Mean'], ['p95_nm', 'P95'], ['p99_nm', 'P99'], ['local_max_nm','Local max']]
    : availability ? [['activePct', 'Receiving'], ['silent', 'Silent'], ['unknown', 'Unrecorded']]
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
  const n = points.filter(d => availability ? d.recorded : range ? d.count : d.adsb_pct != null).length
  return <Panel title={title} resource={resource} subtitle={subtitle}
    controls={<Days value={days} set={set} choices={[30, 90, 365]}/>}>
    <ResponsiveContainer width="100%" height={216}>
      <ComposedChart data={points} barCategoryGap={0} margin={{ right: 12, top: 12 }}>
        <CartesianGrid stroke="#283440" vertical={false}/>
        <XAxis dataKey="date" tick={tick} minTickGap={24} tickFormatter={v => v.slice(5)}/>
        <YAxis tick={tick} width={42} domain={[0, range ? 'auto' : 100]} unit={range ? '' : '%'}/>
        <Tooltip contentStyle={tip} cursor={{fill: '#ffffff10'}} formatter={v => fmt(v, 1, range ? ' nm' : '%')}
          labelFormatter={date => {
            const d = byDate.get(date)
            if (!d) return date + ' · no record'
            if (availability) return date + ' · ' + d.active + '/' + d.elapsed + ' min active'
            return date + (range ? ' · ' + fmt(d.count) + ' samples' : '')
          }}/>
        <Legend wrapperStyle={{fontSize: 11}} />
        {series.map(([key, label], i) => range
          ? <Line key={key} name={label} dataKey={key} stroke={palette[i]} dot={{r: 1.5}} isAnimationActive={false}/>
          : <Bar key={key} stackId="share" name={label} dataKey={key} isAnimationActive={false}
              fill={(availability ? ['#57cbbb','#f3b154','#374452'] : palette)[i]}/>)}
      </ComposedChart>
    </ResponsiveContainer>
    <p>{n} of {days} days with records</p>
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
