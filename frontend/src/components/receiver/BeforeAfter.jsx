import { CartesianGrid, Legend, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts'
import { Days, Panel, fmt, palette, useHistory } from './Panels'
import { CLEAR_POINTS, bandLabels, changeSentence, comparisonPoints, percentTicks } from '../../utils/freshness'
import { LINE, TICK, TOOLTIP } from '../../utils/theme'
import { fmtDateTime } from '../../utils/format'
import { useUrlState } from '../../hooks/useUrlState'
import { wholeNumber } from '../../utils/address'
import s from './Receiver.module.css'

const KEEP_S = 30 * 86400
const minuteOf = ts => new Date(ts * 1000).toISOString().slice(0, 16)
const figures = [
  ['complete', 'Complete data', '%', 1], ['range', 'Range (95%)', ' nm', 0], ['signal', 'Typical signal', ' dBFS', 1],
  ['weak', 'Weakest 10%', ' dBFS', 1], ['strong_pct', 'Too strong', '%', 1], ['per_aircraft', 'Messages/s per aircraft', '', 1],
]
// Of the rounded figures, so that it fits the two beside it.
const difference = ({ before, after }, digits, unit) => {
  const d = Number((Number(after.toFixed(digits)) - Number(before.toFixed(digits))).toFixed(digits))
  return (d > 0 ? '+' : d < 0 ? '−' : '') + fmt(Math.abs(d), digits, unit)
}

function Table({ label, rows }) {
  return <div className={s.freshness + ' ' + s.beforeAfter}>
    <table aria-label={label}>
      <thead><tr><th scope="col">{label}</th><th scope="col">Before</th><th scope="col">After</th><th scope="col">Difference</th></tr></thead>
      <tbody>{rows.map(([name, pair, unit, digits, main]) => <tr key={name} className={main ? s.completeRow : undefined}>
        <th scope="row">{name}</th>
        <td>{fmt(pair?.before, digits, unit)}</td><td>{fmt(pair?.after, digits, unit)}</td>
        <td>{pair ? difference(pair, digits, { '%': ' points', ' dBFS': ' dB' }[unit] ?? unit) : '—'}</td>
      </tr>)}</tbody>
    </table>
  </div>
}

function Tip({ active, payload, step }) {
  const p = payload?.[0]?.payload
  if (!active || !p) return null
  return <div style={{ ...TOOLTIP, padding: 10, lineHeight: 1.6 }}>
    <strong>{p.aircraft}–{p.aircraft + step - 1} aircraft</strong>
    <div style={{ color: palette[1] }}>Before · {fmt(p.before, 0, '%')}</div>
    <div style={{ color: palette[2] }}>After · {fmt(p.after, 0, '%')}</div>
  </div>
}

function Result({ data, band, setBand }) {
  const { step, bands_nm: edges, overall, compared, before, after } = data
  const stops = [['before', 'starts'], ['after', 'stops']].filter(([side]) => data[side].note)
  const recorded = <p>Recorded: {fmt(before.minutes / 60, 1)} h before, {fmt(after.minutes / 60, 1)} h after
    {overall && <> · {compared}% of the shorter side could be compared</>}
    {stops.map(([side, words]) => <span key={side}> · The time {side} {words} at your note “{data[side].note.label}”</span>)}</p>
  if (!overall) return <>
    <p className={s.empty}>Not enough recorded at the same traffic yet. Both sides need an hour or more with a similar number of aircraft.</p>
    {recorded}
  </>
  const bands = bandLabels(edges)
  const shown = data.bands[band] ? band : data.bands.findIndex(Boolean)
  const points = comparisonPoints(data, shown)
  return <>
    <p className={s.answer} role="status">{changeSentence(overall)}</p>
    {recorded}
    <div className={s.chartPair}>
      <div>
        <Table label="Positions received" rows={[...bands.map((name, i) => [name, data.bands[i], '%', 0]), ['All distances', overall, '%', 0, true]]}/>
        <Table label="Other figures at the same traffic" rows={figures.filter(([key]) => data.figures[key]).map(([key, ...row]) => [row[0], data.figures[key], ...row.slice(1)])}/>
      </div>
      <div>
        <div className={s.controls}><h3>Positions received by traffic</h3>
          <select aria-label="Distance" value={shown} onChange={e => setBand(+e.target.value)}>
            {bands.map((name, i) => data.bands[i] && <option key={name} value={i}>{name}</option>)}
          </select></div>
        <ResponsiveContainer width="100%" height={300}>
          <LineChart data={points} margin={{ top: 10, right: 18, bottom: 4, left: 0 }}>
            <CartesianGrid stroke={LINE} vertical={false}/>
            <XAxis dataKey="middle" type="number" tick={TICK} minTickGap={12}
              domain={[points[0].aircraft, points.at(-1).aircraft + step]} ticks={[...points.map(p => p.aircraft), points.at(-1).aircraft + step]}/>
            <YAxis tick={TICK} width={48} unit="%" domain={['dataMin', 100]} ticks={percentTicks(points.flatMap(p => [p.before, p.after]))}/>
            <Tooltip content={<Tip step={step}/>}/>
            <Legend wrapperStyle={{ fontSize: 11 }}/>
            <Line name="Before" dataKey="before" stroke={palette[1]} strokeWidth={1.7} dot={{ r: 2.5 }} isAnimationActive={false}/>
            <Line name="After" dataKey="after" stroke={palette[2]} strokeWidth={1.7} dot={{ r: 2.5 }} isAnimationActive={false}/>
          </LineChart>
        </ResponsiveContainer>
        <div className={s.foot}><span>Across: aircraft heard in the air, with and without ADS-B</span></div>
      </div>
    </div>
  </>
}

/** Reception before and after a change to the receiver, at the same traffic. */
export function BeforeAfter() {
  const notes = useHistory('/api/history/receiver/annotations?days=31')
  const [chosen, setAt] = useUrlState('change', 0, wholeNumber)
  const [days, setDays] = useUrlState('change-days', 3, [1, 3, 7, 14])
  const [band, setBand] = useUrlState('change-distance', 1, [0, 1, 2, 3])
  const now = Math.floor(Date.now() / 1000)
  const recent = (notes.data ?? []).filter(n => n.ts > now - KEEP_S).reverse()
  const at = chosen || recent[0]?.ts || 0
  const valid = at > now - KEEP_S && at <= now
  const resource = useHistory(valid ? `/api/history/receiver/reception/compare?at=${at}&days=${days}` : null, 300000)
  const listed = recent.some(n => n.ts === at)
  return <Panel title="Before and after a change" resource={valid ? resource : undefined}
    subtitle="Did a new gain, filter or antenna help? Compared at the same number of aircraft and the same distance"
    controls={<>
      {recent.length > 0 && <span className={s.long}><select aria-label="Change" value={listed ? at : ''} onChange={e => setAt(+e.target.value)}>
        {!listed && <option value="">Another time</option>}
        {recent.map(n => <option key={n.id} value={n.ts}>{fmtDateTime(n.ts)} · {n.label}</option>)}
      </select></span>}
      <label>UTC <input type="datetime-local" aria-label="Time of the change, UTC" className={s.time} min={minuteOf(now - KEEP_S + 60)} max={minuteOf(now)}
        value={at ? minuteOf(at) : ''} onChange={e => e.target.value && setAt(Date.parse(e.target.value + 'Z') / 1000)}/></label>
      <Days value={days} set={setDays} choices={[1, 3, 7, 14]}/>
    </>}>
    {!at ? <p className={s.empty}>Choose when you changed something. Notes you add on Receiver &gt; Now, under “Your notes”, are listed here.</p>
      : !valid ? <p className={s.empty}>Choose a time in the last 30 days.</p>
      : !resource.data?.timed ? <p className={s.empty}>This needs positions from your receiver’s Beast output. Here they come from readsb.</p>
      : <Result data={resource.data} band={band} setBand={setBand}/>}
    <details className={s.about}><summary>How this is compared</summary>
      <p>With more aircraft, more messages are lost, so a quiet day looks better than a busy one. Each group of 20 aircraft and each distance
        is therefore compared with the same group on the other side, and counts equally on both. What only one side has is left out.</p>
      <p>Positions received is the share of ADS-B positions sent that reach you. Between ordinary days it differed by up to {CLEAR_POINTS} points
        on a test station, so a smaller difference says little. The other figures have no such limit yet. Messages per aircraft also
        depends on how often radars ask.</p>
      <p>Weather, interference or another change at the same time can also cause a difference. The 10 minutes on either side of the change are left out,
        and a period stops at your next note. Records go back 30 days.</p>
    </details>
  </Panel>
}
