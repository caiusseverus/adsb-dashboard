import { memo, useState } from 'react'
import ReceiverRaster from '../ReceiverRaster'
import { Deferred, Guard, Panel, fmt, useHistory } from './Panels'
import { Timeline, Daily, Diagnostics } from './History'
import { Coverage, Aircraft } from './Coverage'
import s from './Receiver.module.css'

const cards = [
  ['msgs', 'Local msg/s', 0], ['aircraft', 'Tracked', 0], ['per_aircraft', 'Msg/s per aircraft', 1],
  ['fresh_adsb', 'Fresh ADS-B', 0], ['fresh_mlat', 'Fresh MLAT', 0], ['range', 'P95 range', 1, ' nm'],
  ['weak', 'P10 signal', 1, ' dBFS'], ['rejected', 'Rejected', 2, '%'],
]

const Trend = memo(function Trend({ points, metric }) {
  const values = points.map(p => p[metric]).filter(Number.isFinite)
  if (values.length < 2) return null
  const lo = Math.min(...values), hi = Math.max(...values)
  const d = points.map((p, i) => {
    if (p[metric] == null) return ''
    const y = hi === lo ? 9 : 17 - 16 * (p[metric] - lo) / (hi - lo)
    return (points[i-1]?.[metric] != null ? 'L' : 'M') + i + ' ' + y.toFixed(1)
  }).join(' ')
  return <svg viewBox="0 0 59 18" width="100%" height="18" preserveAspectRatio="none" aria-label="Previous hour">
    <path d={d} fill="none" stroke="#64b9cf" strokeWidth="1.3" vectorEffect="non-scaling-stroke" />
  </svg>
})

function Summary({ r, reference, connected, snapshot }) {
  const age = r.last_message_age_s
  const stale = !connected || age == null || age > 10
  const state = !connected ? 'Cannot reach the dashboard server' : !r.mode ? 'Waiting for data'
    : age == null ? 'No receiver data' : stale ? 'Receiver silent' : 'Receiving'
  const rate = r.local_input != null && r.window_s ? r.local_input / r.window_s : null
  const values = {
    msgs: rate, aircraft: r.tracked ?? snapshot?.aircraft_count,
    per_aircraft: rate != null && r.tracked ? rate / r.tracked : null,
    fresh_adsb: r.fresh_adsb, fresh_mlat: r.fresh_mlat, range: r.range_p95_nm,
    weak: r.signal_p10_dbfs, rejected: r.local_input ? 100 * r.rejected / r.local_input : null,
  }
  const ref = reference.data
  return <section>
    <div className={s.status}>
      <h1>Receiver</h1>
      <strong className={stale ? s.warning : s.healthy}>● {state}</strong>
      {connected && age != null && <span>{r.mode === 'readsb' ? 'Last message' : 'Last local frame'} {fmt(age, 1)} s ago</span>}
      <span className={s.right}>{r.mode?.toUpperCase()} · {fmt(r.window_s)} s window · UTC</span>
    </div>
    <div className={s.summary}>
      {cards.map(([key, label, digits, unit]) => {
        const b = ref?.bands[key]
        const value = connected ? values[key] : null
        const outside = b?.n >= 4 && value != null && (value < b.low || value > b.high)
        return <div key={key}>
          <span>{label}</span>
          <strong>{fmt(value, digits)}<small>{value != null && unit}</small></strong>
          {ref?.trend && <Trend points={ref.trend} metric={key}/>}
          <span className={outside ? s.warning : ''} title={b && b.n + ' sampled days'}>
            {b ? 'Median ' + fmt(b.median, digits) : 'No reference'}
          </span>
          {b?.n >= 4 && <span>{fmt(b.low, digits)} – {fmt(b.high, digits)}</span>}
        </div>
      })}
    </div>
    <div className={s.foot}>
      {reference.error ? <button onClick={reference.retry}>Retry reference</button>
        : ref ? 'Traces show the past hour · Same UTC hour · ' + ref.days + ' of 30 prior days' + (ref.split ? ' · matching weekday/weekend' : '') +
          ' · P10–P90 band from 4+ days · amber outside band' : 'Loading hourly reference…'}
      <span>Queue drops since start {fmt(r.drops_total)}</span>
    </div>
  </section>
}

function Facts({ entries }) {
  return <dl className={s.facts}>{entries.map(([name, value]) => <div key={name}><dt>{name}</dt><dd>{value}</dd></div>)}</dl>
}

function Health({ r, connected }) {
  const stats = r.stats?.age_s > 120 ? {} : r.stats || {}
  const rate = n => n != null && r.window_s ? fmt(n / r.window_s, 1, '/s') : '—'
  const fresh = r.fresh_adsb + r.fresh_mlat
  const seconds = v => fmt(v, 1, ' s')
  const signal = v => fmt(v, 1, ' dBFS')
  const rows = Object.entries(r.df_counts || {}).sort((a,b) => b[1] - a[1])
  const labels = { 0: 'ACAS', 4: 'Altitude', 5: 'Identity', 11: 'All-call', 16: 'ACAS', 17: 'ADS-B', 18: 'Extended squitter', 20: 'Comm-B altitude', 21: 'Comm-B ID', 24: 'Comm-D' }
  return <div className={s.row}>
    <Panel title="Signal & receiver hardware" subtitle="Local signal percentiles from accepted frames with a signal reading">
      <Facts entries={[
        ['Signal samples', fmt(r.signal_samples)], ['Strong ≥ −3 dBFS', fmt(r.strong_pct, 2, '%')],
        ['Median signal', signal(r.signal_p50_dbfs)], ['P90 signal', signal(r.signal_p90_dbfs)],
        ['Noise floor', signal(stats.noise_dbfs)], ['Airspy SNR', fmt(stats.airspy_snr?.median, 1, ' dB')],
        ['Gain', fmt(stats.gain_db ?? stats.airspy_gain, 1)], ['SDR blocks dropped', fmt(stats.blocks_dropped)],
      ]}/>
      <p>{!connected ? 'Cannot reach the dashboard server' : !r.mode ? 'Waiting for data'
        : !r.stats_enabled ? 'Hardware statistics disabled. Enable READSB_STATS_ENABLED with a stats source.'
        : r.stats?.age_s > 120 ? 'Hardware sample stale · ' + seconds(r.stats.age_s) : stats.age_s == null ? 'Waiting for receiver statistics' : 'Hardware sample age ' + seconds(stats.age_s)}</p>
    </Panel>
    <Panel title="Decoder & transport" subtitle="Local rates exclude network and forwarded frames">
      <Facts entries={[
        ['Accepted', rate(r.accepted)], ['Rejected', rate(r.rejected)],
        ['Corrected frames', fmt(r.corrected)], ['SDR samples dropped', fmt(stats.samples_dropped)],
        ['Synthetic MLAT', rate(r.synthetic_input)], ['Forwarded', rate(r.forwarded_input)],
        ['Queue depth', fmt(r.queue_depth) + ' / ' + fmt(r.queue_capacity)], ['P95 decode', fmt(r.decode_p95_ms, 2, ' ms')],
        ['Drops since start', fmt(r.drops_total)], ['Reconnects', fmt(r.reconnects_total)],
      ]}/>
      {Object.entries(r.rejected_reasons || {}).map(([key, count]) => <p key={key}>{key.replaceAll('_',' ')} · {fmt(count)}</p>)}
    </Panel>
    <Panel title="Position continuity" subtitle={'Fresh within ' + seconds(r.pos_fresh_s) + ' · gaps count resumed tracks'}>
      <Facts entries={[
        ['Fresh positions', fmt(r.tracked ? fresh / r.tracked * 100 : null, 1, '%')],
        ['Stale / missing', fmt(r.stale_positions) + ' / ' + fmt(r.no_position)],
        ['Median age', seconds(r.position_age_p50_s)], ['P95 age', seconds(r.position_age_p95_s)],
        ['Median first fix', seconds(r.first_fix_p50_s)], ['MLAT fallbacks', fmt(r.fallbacks)],
        ['Track gaps', fmt(r.gaps)], ['CPR filtered', fmt(stats.cpr_filtered)],
        ['Global CPR OK / bad', fmt(stats.cpr_global_ok) + ' / ' + fmt(stats.cpr_global_bad)],
        ['Local CPR OK', fmt(stats.cpr_local_ok)],
      ]}/>
    </Panel>
    <Panel title="Local message types" subtitle={'Accepted frames · last ' + fmt(r.window_s) + ' complete seconds'}>
      {!rows.length && <p>No local frames in this window</p>}
      {rows.map(([df, n]) => <div key={df} className={s.df}>
        <span>DF{df} {labels[df]}</span><meter min="0" max={r.accepted || 1} value={n}/>
        <span>{rate(n)}</span><span>{fmt(100 * n / r.accepted, 1, '%')}</span>
      </div>)}
    </Panel>
  </div>
}

const History = memo(function History() {
  return <>
    <Deferred><Guard name="timelines"><Timeline /></Guard></Deferred>
    <Deferred><Guard name="daily records"><Daily /></Guard></Deferred>
  </>
})

export default function ReceiverDashboard({ snapshot, connected, onSelectIcao }) {
  const reference = useHistory('/api/history/receiver/reference')
  const [details, setDetails] = useState(false)
  const r = connected ? snapshot?.receiver ?? {} : {}
  return <main className={s.main}>
    <Guard name="receiver summary"><Summary r={r} connected={connected} snapshot={snapshot} reference={reference} /></Guard>
    <Guard name="activity raster"><ReceiverRaster /></Guard>
    <Guard name="receiver diagnostics"><Health r={r} connected={connected} /></Guard>
    <History />
    <Deferred>
      <Guard name="directional coverage"><Coverage /></Guard>
      <Guard name="aircraft positions"><Aircraft aircraft={connected ? snapshot?.aircraft : []} onSelect={onSelectIcao}
        fresh={r.pos_fresh_s} antenna={reference.data?.antenna_ft} /></Guard>
    </Deferred>
    <details className={s.details} onToggle={e => setDetails(e.currentTarget.open)}>
      <summary>Detailed diagnostics · Traffic scatter, distributions and signal heatmap</summary>
      {details && <Guard name="detailed diagnostics"><Diagnostics snapshot={connected ? snapshot : null} /></Guard>}
    </details>
  </main>
}
