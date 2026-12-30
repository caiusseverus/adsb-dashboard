import { CartesianGrid, Legend, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts'
import { Days, Panel, fmt, palette, useHistory } from './Panels'
import { bandLabels, percentTicks, trafficPoints } from '../../utils/freshness'
import { LINE, TICK, TOOLTIP } from '../../utils/theme'
import { useUrlState } from '../../hooks/useUrlState'
import s from './Receiver.module.css'

function Tip({ active, payload, step, bands }) {
  const p = payload?.[0]?.payload
  if (!active || !p) return null
  return <div style={{ ...TOOLTIP, padding: 10, lineHeight: 1.6 }}>
    <strong>{p.aircraft}–{p.aircraft + step - 1} aircraft</strong> · {fmt(p.minutes)} min
    {bands.map((band, i) => p['received' + i] != null && <div key={band} style={{ color: palette[i] }}>
      {band} · {fmt(p['received' + i], 0, '%')} · {fmt(p.timed[i])} checks</div>)}
  </div>
}

export function ReceptionByTraffic() {
  const [days, set] = useUrlState('reception-days', 7, [1, 3, 7, 14, 30])
  const resource = useHistory('/api/history/receiver/reception?days=' + days, 300000)
  const { step, bands_nm: edges = [], timed } = resource.data ?? {}
  const points = trafficPoints(resource.data)
  const bands = bandLabels(edges)
  const shares = points.flatMap(p => bands.map((_, i) => p['received' + i]))
  return <Panel title="Positions received by traffic" resource={resource}
    subtitle="Share of the positions sent by aircraft with ADS-B that reach you, against the number of aircraft in the air"
    controls={<Days value={days} set={set} choices={[1, 3, 7, 14, 30]}/>}>
    {!timed ? <p className={s.empty}>This needs positions from your receiver’s Beast output. Here they come from readsb.</p>
      : !shares.some(Number.isFinite) ? <p className={s.empty}>Not enough recorded yet. A quiet night and a busy day are needed to see the difference.</p>
      : <>
        <ResponsiveContainer width="100%" height={340}>
          <LineChart data={points} margin={{ top: 10, right: 18, bottom: 4, left: 0 }}>
            <CartesianGrid stroke={LINE} vertical={false}/>
            <XAxis dataKey="middle" type="number" tick={TICK} minTickGap={12}
              domain={[points[0].aircraft, points.at(-1).aircraft + step]} ticks={[...points.map(p => p.aircraft), points.at(-1).aircraft + step]}/>
            <YAxis tick={TICK} width={48} unit="%" domain={['dataMin', 100]} ticks={percentTicks(shares)}/>
            <Tooltip content={<Tip step={step} bands={bands}/>}/>
            <Legend wrapperStyle={{ fontSize: 11 }}/>
            {bands.map((band, i) => <Line key={band} name={band} dataKey={'received' + i} stroke={palette[i]}
              strokeWidth={1.7} dot={{ r: 2.5 }} isAnimationActive={false}/>)}
          </LineChart>
        </ResponsiveContainer>
        <div className={s.foot}><span>Across: aircraft heard in the air, with and without ADS-B</span></div>
      </>}
    {timed && <details className={s.about}><summary>What this shows</summary>
      <p>In the air, an aircraft sends its position about twice a second, whether or not the frequency is free. Every 10 seconds the
        dashboard checks how many aircraft sent one that arrived in the last 0.4 seconds. That gives the share received, within a few percent.</p>
      <p>With more aircraft, more is lost. The likely reason is that messages overlap. Interference and the limits of the receiver can add to it,
        and day and night differ in more than traffic. To judge a change to your receiver, compare the same distance and the same traffic.</p>
      <p>Each point is a group of {step} aircraft, with at least 10 minutes and 200 checks.</p>
    </details>}
  </Panel>
}
