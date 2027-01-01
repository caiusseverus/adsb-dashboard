import { memo } from 'react'
import { percent, qualityPoint } from '../../utils/receiverQuality'
import { useVisibleHistory } from './Quality'
import { MIN_SAMPLES, bandLabels, freshnessPoint, percentTicks } from '../../utils/freshness'
import { ResponsiveContainer, ComposedChart, Bar, Line, ReferenceLine, XAxis, YAxis, Tooltip, Legend, CartesianGrid } from 'recharts'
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
  metadata: [
    ['Signal bytes · %', ['zero', 'Byte 0'], ['maximum', 'Byte 255'], ['missing', 'Missing / invalid']],
    ['Mean levels per measured minute', ['signal_levels', 'Levels used']],
  ],
  encoding: [
    ['100 ft share · %', ['gillham', 'Gillham']],
    ['Classified reports', ['reports', 'Reports']],
  ],
  completeness: [
    ['Complete data · %', ['complete', 'All aircraft with ADS-B']],
    ['Complete data by distance · %', ...bandLabels([50, 100, 150]).map((band, i) => ['band' + i, band])],
    ['Positions received by distance · %', ...bandLabels([50, 100, 150]).map((band, i) => ['received' + i, band])],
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

const groupNames = { traffic: 'Traffic', rf: 'Signal', metadata: 'Signal metadata', encoding: 'Altitude encoding', completeness: 'Complete data', range: 'Range', decoder: 'Rejected and dropped' }
const recorded = (points, series) => points.some(p => series.some(([key]) => p[key] != null))

// The axis has no room for the year: "23 Dec 14:05".
const dateTime = ts => fmtDateTime(ts).replace(/ \d{4},| UTC/g, '')

function QualityTip({ active, payload, encoding }) {
  const p = payload?.[0]?.payload
  if (!active || !p) return null
  return <div style={{ ...TOOLTIP, padding: 10, lineHeight: 1.6, maxWidth: 220, whiteSpace: 'normal', overflowWrap: 'anywhere' }}>
    <strong>{fmtDateTime(p.ts)}</strong>
    {encoding ? <>
      <div>25 ft · {fmt(p.alt25)}</div>
      <div>100 ft · {fmt(p.alt100)} ({percent(p.gillham)})</div>
      <div>{fmt(p.reports)} reports · {fmt(p.alt_minutes)} min</div>
    </> : <>
      <div>Byte 0 · {fmt(p.signal_zero)} ({percent(p.zero)})</div>
      <div>Byte 255 · {fmt(p.signal_max)} ({percent(p.maximum)})</div>
      <div>Missing · {fmt(p.signal_missing)} ({percent(p.missing)})</div>
      <div>{fmt(p.signal_measured)} measured · {fmt(p.signal_minutes)} min</div>
      <div>Mean levels · {fmt(p.signal_levels, 2)}</div>
    </>}
    {p.events?.map(e => <div key={e.id}>{utc(e.ts)} · {e.label}</div>)}
  </div>
}

export function Timeline({ readsb }) {
  const [hours, setHours] = useUrlState('timeline-hours', 24, [1, 6, 24, 168, 720])
  const [chosen, setMode] = useUrlState('timeline', 'traffic', Object.keys(groups))
  const quality = chosen === 'metadata' || chosen === 'encoding'
  const complete = chosen === 'completeness'
  const annotated = quality || complete
  const resource = useVisibleHistory('/api/history/receiver/' + (complete ? 'freshness/history' : 'timeline') + '?hours=' + hours
    + (quality ? '&quality=true' : ''))
  const raw = resource.data?.points ?? []
  const points = quality ? raw.map(qualityPoint) : complete ? raw.map(freshnessPoint) : raw
  const coverage = chosen === 'encoding' ? 'alt_minutes' : quality ? 'signal_minutes' : complete ? 'minutes' : 'n'
  const minutes = points.reduce((sum, p) => sum + (p[coverage] || 0), 0)
  const changes = annotated ? points.filter(p => p.events?.length) : []
  // With readsb some charts can never fill: offer only those with something in them.
  const chartsOf = key => groups[key].filter(([, ...series]) => key === 'metadata' || key === 'encoding' || !readsb || recorded(points, series))
  const modes = Object.keys(groups).filter(key => key === 'traffic' || key === 'metadata' || key === 'encoding' || chartsOf(key).length)
  const mode = modes.includes(chosen) ? chosen : 'traffic'
  const charts = chartsOf(mode)
  return <Panel title="Performance over time" resource={resource}
    subtitle={points.length ? fmt(minutes) + ' of ' + fmt(hours * 60) + ' minutes recorded · UTC' : ''}
    controls={<>
      <select aria-label="Timeline metrics" value={mode} onChange={e => setMode(e.target.value)}>
        {modes.map(key => <option key={key} value={key}>{groupNames[key]}</option>)}
      </select>
      <select aria-label="Timeline period" value={hours} onChange={e => setHours(+e.target.value)}>
        {[1, 6, 24, 168, 720].map(h => <option key={h} value={h}>{h <= 24 ? h + 'h' : h / 24 + 'd'}</option>)}
      </select></>}>
    {chosen === 'metadata' && <p>Byte 0 and 255 use measured bytes. Missing uses all local inputs. Levels exclude minutes with no measured bytes.</p>}
    {chosen === 'encoding' && <p>100 ft reports as a share of all classified barometric reports. Gaps indicate no classified reports or unavailable data.</p>}
    {complete && <p>Airborne aircraft whose position, altitude, ground speed and track were all heard within 15 seconds.
      Gaps by distance have fewer than {MIN_SAMPLES} checks. Positions received is the share of the about two that each aircraft sends every second;
      its gaps have fewer than 100 checks.</p>}
    <div className={s.chartPair}>
      {!charts.length && <p className={s.empty}>No data for this period</p>}
      {charts.map(([title, ...series]) => <div key={title}>
        <h3>{title}</h3>
        {recorded(points, series) ?
          <ResponsiveContainer width="100%" height={214}>
            <ComposedChart syncId="rx-time" data={points} margin={{ top: 10, right: 18, bottom: 0, left: 0 }}>
              <CartesianGrid stroke={LINE} vertical={false} />
              <XAxis dataKey="ts" tick={TICK} minTickGap={24} tickFormatter={hours > 24 ? dateTime : utc} />
              <YAxis tick={TICK} width={48} tickFormatter={v => v >= 10000 ? v / 1000 + 'k' : v} domain={mode === 'rf' && series.length > 1 ? ['auto', 0] : complete ? ['dataMin', 100] : [0, 'auto']}
                ticks={complete ? percentTicks(points.flatMap(p => series.map(([key]) => p[key]))) : undefined}/>
              {changes.map(p => <ReferenceLine key={p.ts} x={p.ts} stroke={palette[2]} strokeDasharray="4 3" />)}
              {quality ? <Tooltip filterNull={false} content={<QualityTip encoding={mode === 'encoding'}/>} />
                : <Tooltip contentStyle={TOOLTIP} labelFormatter={fmtDateTime} formatter={complete ? v => fmt(v, 1, '%') : undefined} />}
              <Legend wrapperStyle={{fontSize: 11}}/>
              {series[0][0] === 'reports' ? <Bar dataKey="reports" name="Reports" fill={palette[1]} isAnimationActive={false}/> :
                series.filter(one => annotated || !readsb || recorded(points, [one])).map(([key, name], i) => <Line key={key} name={name} dataKey={key} stroke={SOURCE[key] ?? palette[i]}
                strokeWidth={1.7} dot={annotated || points.length <= 60 ? {r: 1} : false} isAnimationActive={false}/>)}
            </ComposedChart>
          </ResponsiveContainer> : <p className={s.empty}>No data for this period</p>}
      </div>)}
    </div>
    {changes.length > 0 && <details><summary>Receiver changes</summary>
      {changes.flatMap(p => p.events.map(e => <p key={e.id}>{fmtDateTime(e.ts)} · {e.label}</p>))}
    </details>}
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
        {/* Shares that add up to 100.00000000000001 must not stretch the axis, which then prints that number. */}
        <YAxis tick={TICK} width={42} domain={[0, range ? 'auto' : 100]} allowDataOverflow={!range} unit={range ? '' : '%'}/>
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
