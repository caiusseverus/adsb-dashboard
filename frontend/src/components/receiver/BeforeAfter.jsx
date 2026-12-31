import { CartesianGrid, Legend, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts'
import { Days, Panel, fmt, palette, useHistory } from './Panels'
import { CLEAR_POINTS, bandLabels, changeSentence, comparisonPoints, noPositions, percentTicks, periodRange, periodsProblem, stretches } from '../../utils/freshness'
import { LINE, TICK, TOOLTIP } from '../../utils/theme'
import { fmtDateTime } from '../../utils/format'
import { useUrlState } from '../../hooks/useUrlState'
import { wholeNumber } from '../../utils/address'
import s from './Receiver.module.css'

const KEEP_S = 30 * 86400
const minuteOf = ts => new Date(ts * 1000).toISOString().slice(0, 16)
const figures = [
  ['complete', 'Complete data', '%', 1], ['range', 'Range (95%)', ' nm', 0], ['signal', 'Typical signal', ' dBFS', 1],
  ['weak', 'Weakest 10%', ' dBFS', 1], ['p90', 'Strongest 10%', ' dBFS', 1], ['noise', 'Noise', ' dBFS', 1], ['strong_pct', 'Too strong', '%', 1],
  ['per_aircraft', 'Messages/s per aircraft', '', 1], ['rejected', 'Rejected messages', '%', 2],
]
// Of the rounded figures, so that it fits the two beside it.
const difference = ({ before, after }, digits, unit) => {
  const d = Number((Number(after.toFixed(digits)) - Number(before.toFixed(digits))).toFixed(digits))
  return (d > 0 ? '+' : d < 0 ? '−' : '') + fmt(Math.abs(d), digits, unit)
}

function Table({ label, rows, sides }) {
  return <div className={s.freshness + ' ' + s.beforeAfter}>
    <table aria-label={label}>
      <thead><tr><th scope="col">{label}</th>{sides.map(side => <th scope="col" key={side}>{side}</th>)}<th scope="col">Difference</th></tr></thead>
      <tbody>{rows.map(([name, pair, unit, digits, main]) => <tr key={name} className={main ? s.completeRow : undefined}>
        <th scope="row">{name}</th>
        <td>{fmt(pair?.before, digits, unit)}</td><td>{fmt(pair?.after, digits, unit)}</td>
        <td>{pair ? difference(pair, digits, { '%': ' points', ' dBFS': ' dB' }[unit] ?? unit) : '—'}</td>
      </tr>)}</tbody>
    </table>
  </div>
}

function Tip({ active, payload, step, sides }) {
  const p = payload?.[0]?.payload
  if (!active || !p) return null
  return <div style={{ ...TOOLTIP, padding: 10, lineHeight: 1.6 }}>
    <strong>{p.aircraft}–{p.aircraft + step - 1} aircraft</strong>
    <div style={{ color: palette[1] }}>{sides[0]} · {fmt(p.before, 0, '%')}</div>
    <div style={{ color: palette[2] }}>{sides[1]} · {fmt(p.after, 0, '%')}</div>
  </div>
}

function Result({ data, band, setBand, sides, sentence, notes = '' }) {
  const { step, bands_nm: edges, overall, compared, before, after } = data
  const stops = [['before', 'starts'], ['after', 'stops']].filter(([side]) => data[side].note)
  const hours = ({ minutes, figure_minutes }) => fmt((overall ? minutes : Math.max(minutes, figure_minutes)) / 60, 1)
  const recorded = <p>Recorded: {sides[0].toLowerCase()} {hours(before)} h, {sides[1].toLowerCase()} {hours(after)} h
    {overall && <> · {compared}% of the shorter side could be compared</>}
    {stops.map(([side, words]) => <span key={side}> · The time {side} {words} at your note “{data[side].note.label}”</span>)}{notes}</p>
  const others = figures.filter(([key]) => data.figures[key]).map(([key, name, unit, digits]) => [name, data.figures[key], unit, digits])
  const otherTable = others.length > 0 && <Table sides={sides} label="Other figures at the same traffic" rows={others}/>
  if (!overall) return <>
    <p className={otherTable ? undefined : s.empty} role="status">{noPositions(data, others.length > 0)}</p>
    {recorded}
    {otherTable && <div className={s.chartPair}>{otherTable}</div>}
  </>
  const bands = bandLabels(edges)
  const shown = data.bands[band] ? band : data.bands.findIndex(Boolean)
  const points = comparisonPoints(data, shown)
  return <>
    <p className={s.answer} role="status">{sentence(overall)}</p>
    {recorded}
    <div className={s.chartPair}>
      <div>
        <Table sides={sides} label="Positions received" rows={[...bands.map((name, i) => [name, data.bands[i], '%', 0]), ['All distances', overall, '%', 0, true]]}/>
        {otherTable}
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
            <Tooltip content={<Tip step={step} sides={sides}/>}/>
            <Legend wrapperStyle={{ fontSize: 11 }}/>
            <Line name={sides[0]} dataKey="before" stroke={palette[1]} strokeWidth={1.7} dot={{ r: 2.5 }} isAnimationActive={false}/>
            <Line name={sides[1]} dataKey="after" stroke={palette[2]} strokeWidth={1.7} dot={{ r: 2.5 }} isAnimationActive={false}/>
          </LineChart>
        </ResponsiveContainer>
        <div className={s.foot}><span>Across: aircraft heard in the air, with and without ADS-B</span></div>
      </div>
    </div>
  </>
}

const Time = ({ value, set, now, label }) => <input type="datetime-local" aria-label={label} className={s.time} min={minuteOf(now - KEEP_S + 60)}
  max={minuteOf(now)} value={value ? minuteOf(value) : ''} onChange={e => e.target.value && set(Date.parse(e.target.value + 'Z') / 1000)}/>

function Answer({ url, ...props }) {
  const resource = useHistory(url, 300000)
  if (resource.error) return <p role="alert">Could not update. <button onClick={resource.retry}>Retry</button></p>
  if (!resource.data) return <p className={s.empty}>Loading…</p>
  return <Result data={resource.data} {...props}/>
}

function AroundChange({ notes, now, ...props }) {
  const [chosen, setAt] = useUrlState('change', 0, wholeNumber)
  const [days, setDays] = useUrlState('change-days', 3, [1, 3, 7, 14])
  const recent = [...notes].reverse()
  const at = chosen || recent[0]?.ts || 0
  const listed = recent.some(n => n.ts === at)
  return <>
    <div className={s.controls}>
      {recent.length > 0 && <span className={s.long}><select aria-label="Change" value={listed ? at : ''} onChange={e => setAt(+e.target.value)}>
        {!listed && <option value="">Another time</option>}
        {recent.map(n => <option key={n.id} value={n.ts}>{fmtDateTime(n.ts)} · {n.label}</option>)}
      </select></span>}
      <label>UTC <Time value={at} set={setAt} now={now} label="Time of the change, UTC"/></label>
      <Days value={days} set={setDays} choices={[1, 3, 7, 14]}/>
    </div>
    {!at ? <p className={s.empty}>Choose when you changed something. Notes you add on Receiver &gt; Now, under “Your notes”, are listed here.</p>
      : at <= now - KEEP_S || at > now ? <p className={s.empty}>Choose a time in the last 30 days.</p>
      : <Answer {...props} url={`/api/history/receiver/reception/compare?at=${at}&days=${days}`} sides={['Before', 'After']} sentence={changeSentence}/>}
  </>
}

const readPeriod = text => periodRange(text) ? text : undefined
const twoPeriods = overall => changeSentence(overall, ['in the first period', 'in the second'], 'in the second period')

function TwoPeriods({ notes, now, ...props }) {
  const between = stretches(notes)
  const [first, setFirst] = useUrlState('first', between[1]?.value ?? '', readPeriod)
  const [second, setSecond] = useUrlState('second', between[0]?.value ?? '', readPeriod)
  const ranges = [first, second].map(periodRange)
  const problem = ranges[0] && ranges[1] && periodsProblem(...ranges, now, now - KEEP_S)
  // A stretch between notes has none of its own inside; other dates may span a change.
  const inside = ranges.flatMap((p, i) => !p ? [] : notes.filter(n => n.ts > p.start && n.ts < (p.end || now))
    .map(n => ` · The ${i ? 'second' : 'first'} period includes your note “${n.label}”`)).join('')
  const url = ranges[0] && ranges[1] && !problem && '/api/history/receiver/reception/periods?'
    + ranges.map((p, i) => `start${i + 1}=${p.start}&end${i + 1}=${p.end}`).join('&')
  return <>
    {[['First', first, setFirst], ['Second', second, setSecond]].map(([name, value, set], i) => {
      const { start = 0, end = 0 } = ranges[i] ?? {}
      const change = p => set((p.start || '') + '-' + (p.end || ''))
      return <div key={name} className={s.controls + ' ' + s.period}>
        <strong>{name}</strong>
        {between.length > 0 && <span className={s.long}><select aria-label={name + ' period'} value={between.some(b => b.value === value) ? value : ''} onChange={e => set(e.target.value)}>
          {!between.some(b => b.value === value) && <option value="">Other dates</option>}
          {between.map(b => <option key={b.value} value={b.value}>{b.label}</option>)}
        </select></span>}
        <label>From <Time value={ranges[i] ? start || now - KEEP_S + 60 : 0} set={start => change({ start, end })} now={now} label={name + ' period from, UTC'}/></label>
        <label>to <Time value={ranges[i] ? end || now : 0} set={end => change({ start, end })} now={now} label={name + ' period to, UTC'}/></label> UTC
      </div>
    })}
    {!url ? <p className={s.empty}>{problem || 'Choose two periods. With notes on Receiver > Now, under “Your notes”, the times between your changes are listed here.'}</p>
      : <Answer {...props} url={url} sides={['First', 'Second']} sentence={twoPeriods} notes={inside}/>}
  </>
}

/** Reception with two states of the receiver, at the same traffic. */
export function BeforeAfter() {
  const resource = useHistory('/api/history/receiver/annotations?days=31')
  const [way, setWay] = useUrlState('compare', 'change', ['change', 'periods'])
  const [band, setBand] = useUrlState('change-distance', 1, [0, 1, 2, 3])
  const now = Math.floor(Date.now() / 1000)
  const notes = (resource.data ?? []).filter(n => n.ts > now - KEEP_S && n.ts <= now)
  const Way = way === 'periods' ? TwoPeriods : AroundChange
  return <Panel title="Before and after a change"
    subtitle="Did a new gain, filter or antenna help? Compared at the same number of aircraft and the same distance"
    controls={<select aria-label="What to compare" value={way} onChange={e => setWay(e.target.value)}>
      <option value="change">Around one change</option><option value="periods">Any two periods</option>
    </select>}>
    {resource.data || resource.error ? <Way notes={notes} now={now} band={band} setBand={setBand}/> : <p className={s.empty}>Loading…</p>}
    <details className={s.about}><summary>How this is compared</summary>
      <p>With more aircraft, more messages are lost, so a quiet day looks better than a busy one. Each group of 20 aircraft and each distance
        is therefore compared with the same group on the other side, and counts equally on both. What only one side has is left out.</p>
      <p>Positions received is the share of ADS-B positions sent that reach you. Between ordinary days it differed by up to {CLEAR_POINTS} points
        on a test station, so a smaller difference says little. The other figures have no such limit yet, and are
        compared as far back as each was recorded. Messages per aircraft also
        depends on how often radars ask.</p>
      <p>Around one change, a period stops at your next note. With any two periods you can compare two set-ups directly, whatever you changed in between.
        The 10 minutes on either side of a note are left out.</p>
      <p>Weather, interference or another change at the same time can also cause a difference. Records go back 30 days.</p>
    </details>
  </Panel>
}
