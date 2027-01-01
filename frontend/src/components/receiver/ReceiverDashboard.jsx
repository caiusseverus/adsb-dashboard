import { Quality, useVisibleHistory } from './Quality'
import { memo, useState } from 'react'
import ReceiverRaster from '../ReceiverRaster'
import { Deferred, Guard, Panel, fmt, useHistory } from './Panels'
import { Timeline, Daily, Diagnostics } from './History'
import { Coverage, Aircraft } from './Coverage'
import { Completeness } from './Completeness'
import { ReceptionByTraffic } from './Reception'
import { SignalWarnings } from './SignalWarnings'
import { completeShare } from '../../utils/freshness'
import s from './Receiver.module.css'

const cards = [
  ['msgs', 'Messages/s', 0], ['aircraft', 'Aircraft', 0], ['per_aircraft', 'Messages/s per aircraft', 1],
  ['fresh_adsb', 'ADS-B positions', 0], ['fresh_mlat', 'MLAT positions', 0], ['complete', 'Complete data', 0, '%'], ['range', 'Range (95%)', 1, ' nm'],
  ['weak', 'Weakest 10% signal', 1, ' dBFS'], ['rejected', 'Rejected messages', 2, '%'],
]
// readsb hands over aircraft, not messages, so nothing about single messages can be measured.
const fromReadsb = r => r.mode === 'readsb'
const needMessages = new Set(['complete', 'per_aircraft', 'weak', 'rejected'])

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

function Summary({ r, reference, connected, snapshot, freshness }) {
  const age = r.last_message_age_s
  const stale = !connected || age == null || age > 10
  const state = !connected ? 'Cannot reach the dashboard server' : !r.mode ? 'Waiting for data'
    : age == null ? 'No receiver data' : stale ? 'No messages from receiver' : 'Receiving'
  const readsb = fromReadsb(r)
  const shown = cards.filter(([key]) => !readsb || !needMessages.has(key))
  const rate = r.local_input != null && r.window_s ? r.local_input / r.window_s : null
  const values = {
    msgs: readsb ? snapshot?.msg_per_sec : rate, aircraft: r.tracked ?? snapshot?.aircraft_count,
    per_aircraft: rate != null && r.tracked ? rate / r.tracked : null,
    fresh_adsb: r.fresh_adsb, fresh_mlat: r.fresh_mlat, complete: completeShare(freshness.data?.recent), range: r.range_p95_nm,
    weak: r.signal_p10_dbfs, rejected: r.local_input ? 100 * r.rejected / r.local_input : null,
  }
  const ref = reference.data
  return <section>
    <div className={s.status}>
      <h1>Receiver</h1>
      <strong className={stale ? s.warning : s.healthy}>● {state}</strong>
      {connected && age != null && <span>Last message {fmt(age, 1)} s ago</span>}
      <span className={s.right}>{r.window_s != null && fmt(r.window_s) + ' s average'}</span>
    </div>
    <div className={s.summary} style={{ '--cards': shown.length }}>
      {shown.map(([key, label, digits, unit]) => {
        const b = ref?.bands[key]
        const value = connected ? values[key] : null
        const outside = b?.n >= 4 && value != null && (value < b.low || value > b.high)
        return <div key={key}>
          <span>{label}</span>
          <strong>{fmt(value, digits)}<small>{value != null && unit}</small></strong>
          {ref?.trend && <Trend points={ref.trend} metric={key}/>}
          {ref && <span className={outside ? s.warning : ''}>
            {b ? 'Usual ' + fmt(b.median, digits) + (b.n >= 4 ? ' (' + fmt(b.low, digits) + ' to ' + fmt(b.high, digits) + ')' : '')
              : !(readsb && key === 'msgs') && 'Not enough history'}
          </span>}
        </div>
      })}
    </div>
    <div className={s.foot}>
      {reference.error ? <span>Could not load usual values. <button onClick={reference.retry}>Retry</button></span>
        : ref ? 'Lines show the past hour. “Usual” is this hour over the past 30 days; amber is outside it.' : 'Loading…'}
    </div>
    {readsb && <p className={s.foot}>This station is fed by readsb, which does not pass on single messages. Signal, rejected messages and message types are left out.</p>}
  </section>
}

// An entry's third value is false where this station cannot measure it.
function Facts({ entries }) {
  return <dl className={s.facts}>{entries.filter(([, , measured = true]) => measured).map(([name, value]) => <div key={name}><dt>{name}</dt><dd>{value}</dd></div>)}</dl>
}

function ReplyConflicts() {
  const { data, error, retry } = useHistory('/api/history/receiver/reply-conflicts', 5000)
  if (!data?.enabled && !error) return null
  const counts = data?.counts ?? {}
  const skipped = (counts.late ?? 0) + (counts.crowded ?? 0) + (counts.overflow ?? 0) + (data?.dropped ?? 0)
  return <section className={s.quality}>
    <h3>Conflicting replies</h3>
    {error && <p role="alert">Could not refresh reply counts. <button onClick={retry}>Retry</button></p>}
    {data?.enabled && <>
      <p>Since startup · Monitoring only · No automatic rejection</p>
      {!data.running ? <p role="alert">Monitor stopped</p>
        : !data.updated_at ? <p>Waiting for surveillance replies</p>
        : <p>Last update {new Date(data.updated_at * 1000).toLocaleTimeString()}</p>}
      <dl className={s.qualityStats}>
        <div><dt>Scored</dt><dd>{fmt(counts.scored ?? 0)}</dd></div>
        <div><dt>Suspect</dt><dd>{fmt(counts.suspect ?? 0)}</dd></div>
        <div><dt>Unresolved</dt><dd>{fmt(counts.unresolved ?? 0)}</dd></div>
      </dl>
      {(skipped > 0 || data.errors > 0) && <p role="alert">Monitor skipped {fmt(skipped)} replies · {fmt(data.errors)} errors</p>}
      <details><summary>How replies are counted</summary>
        <p>When nearly simultaneous copies point to different aircraft, nearby altitudes can support one copy
          and flag the other as suspect. Each copy counts separately. Ambiguous copies remain unresolved.</p>
        <Facts entries={[
          ['Supported copies', fmt(counts.supported ?? 0)],
          ['Isolated altitude outliers', fmt(counts.outlier ?? 0)],
          ['Queued for monitoring', fmt(data.queued)],
        ]}/>
      </details>
    </>}
  </section>
}

function Health({ r, connected, freshness }) {
  const quality = useVisibleHistory('/api/history/receiver/quality')
  const stats = r.stats?.age_s > 120 ? {} : r.stats || {}
  const rate = n => n != null && r.window_s ? fmt(n / r.window_s, 1, '/s') : '—'
  const fresh = r.fresh_adsb + r.fresh_mlat
  const seconds = v => fmt(v, 1, ' s')
  const signal = v => fmt(v, 1, ' dBFS')
  const rows = Object.entries(r.df_counts || {}).sort((a,b) => b[1] - a[1])
  const messages = !fromReadsb(r)
  const hardware = Boolean(r.stats_enabled)
  const labels = { 0: 'ACAS', 4: 'Altitude', 5: 'Identity', 11: 'All-call', 16: 'ACAS', 17: 'ADS-B', 18: 'Extended squitter', 20: 'Comm-B altitude', 21: 'Comm-B ID', 24: 'Comm-D' }
  return <div className={s.row}>
    <Panel title={messages ? 'Signal and receiver hardware' : 'Receiver hardware'}>
      <Facts entries={[
        ['Messages with a signal reading', fmt(r.signal_samples), messages], ['Too strong (≥ −3 dBFS)', fmt(r.strong_pct, 2, '%'), messages],
        ['Typical signal', signal(r.signal_p50_dbfs), messages], ['Strongest 10% signal', signal(r.signal_p90_dbfs), messages],
        ['Noise floor', signal(stats.noise_dbfs), hardware], ['Airspy SNR', fmt(stats.airspy_snr?.median, 1, ' dB'), stats.airspy_snr != null],
        ['Gain', fmt(stats.gain_db ?? stats.airspy_gain, 1), hardware], ['Radio data blocks lost', fmt(stats.blocks_dropped), hardware],
      ]}/>
      <p>{!connected ? 'Cannot reach the dashboard server' : !r.mode ? 'Waiting for data'
        : !r.stats_enabled ? <>Receiver hardware statistics are off. To show noise and gain, set <code>READSB_STATS_ENABLED=true</code> in the server’s <code>backend/.env</code>.</>
        : r.stats?.age_s > 120 ? 'Hardware statistics last updated ' + seconds(r.stats.age_s) + ' ago'
          : stats.age_s == null && 'Waiting for hardware statistics'}</p>
      <Quality resource={quality}/>
    </Panel>
    {messages && <Panel title="Decoder">
      <Facts entries={[
        ['Accepted', rate(r.accepted)], ['Rejected', rate(r.rejected)],
        ['Repaired', fmt(r.corrected)], ['Radio samples lost', fmt(stats.samples_dropped), hardware],
        ['MLAT results', rate(r.synthetic_input)], ['From other stations', rate(r.forwarded_input)],
        ['Waiting to be decoded', fmt(r.queue_depth) + ' of ' + fmt(r.queue_capacity)], ['Decoding time (95%)', fmt(r.decode_p95_ms, 2, ' ms')],
        ['Dropped since start', fmt(r.drops_total)], ['Reconnections', fmt(r.reconnects_total)],
      ]}/>
      {Object.entries(r.rejected_reasons || {}).map(([key, count]) => <p key={key}>{key.replaceAll('_',' ')}: {fmt(count)}</p>)}
      <ReplyConflicts/>
    </Panel>}
    <Panel title="Position quality" subtitle={r.pos_fresh_s != null && 'Positions in the last ' + fmt(r.pos_fresh_s) + ' s'}>
      <Facts entries={[
        ['Aircraft with a position', fmt(r.tracked ? fresh / r.tracked * 100 : null, 1, '%')],
        ['Old / no position', fmt(r.stale_positions) + ' / ' + fmt(r.no_position)],
        ['Typical age', seconds(r.position_age_p50_s)], ['Oldest 5%', seconds(r.position_age_p95_s)],
        ['Typical time to first position', seconds(r.first_fix_p50_s)], ['Changed to MLAT', fmt(r.fallbacks)],
        ['Interrupted tracks', fmt(r.gaps)], ['Positions ruled out by readsb', fmt(stats.cpr_filtered), hardware],
        ['Full positions good / bad', fmt(stats.cpr_global_ok) + ' / ' + fmt(stats.cpr_global_bad), hardware],
        ['Short-range positions good', fmt(stats.cpr_local_ok), hardware],
      ]}/>
    </Panel>
    {messages && <Panel title="Message types" subtitle={r.window_s != null && 'Last ' + fmt(r.window_s) + ' s'}>
      {!rows.length && <p>No messages received</p>}
      {rows.map(([df, n]) => <div key={df} className={s.df}>
        <span>DF{df} {labels[df]}</span><meter min="0" max={r.accepted || 1} value={n}/>
        <span>{rate(n)}</span><span>{fmt(100 * n / r.accepted, 1, '%')}</span>
      </div>)}
      <Quality resource={quality} altitude/>
    </Panel>}
    <Completeness resource={freshness}/>
    <Guard name="positions received by traffic"><ReceptionByTraffic/></Guard>
  </div>
}

const History = memo(function History({ readsb }) {
  return <>
    <Deferred><Guard name="timelines"><Timeline readsb={readsb} /></Guard></Deferred>
    <Deferred><Guard name="daily records"><Daily /></Guard></Deferred>
  </>
})

export default function ReceiverDashboard({ snapshot, connected, onSelectIcao }) {
  const reference = useHistory('/api/history/receiver/reference')
  const freshness = useVisibleHistory('/api/history/receiver/freshness')
  const [details, setDetails] = useState(false)
  const r = connected ? snapshot?.receiver ?? {} : {}
  return <main className={s.main}>
    <Guard name="receiver summary"><Summary r={r} connected={connected} snapshot={snapshot} reference={reference} freshness={freshness} /></Guard>
    <Guard name="signal warnings"><SignalWarnings /></Guard>
    <Guard name="activity by time of day"><ReceiverRaster readsb={fromReadsb(r)} noise={Boolean(r.stats_enabled)} /></Guard>
    <Guard name="receiver diagnostics"><Health r={r} connected={connected} freshness={freshness} /></Guard>
    <History readsb={fromReadsb(r)} />
    <Deferred>
      <Guard name="directional coverage"><Coverage /></Guard>
      <Guard name="aircraft positions"><Aircraft readsb={fromReadsb(r)} aircraft={connected ? snapshot?.aircraft : []} onSelect={onSelectIcao}
        fresh={r.pos_fresh_s} antenna={reference.data?.antenna_ft} /></Guard>
    </Deferred>
    <details className={s.details} onToggle={e => setDetails(e.currentTarget.open)}>
      <summary>More charts</summary>
      {details && <Guard name="more charts"><Diagnostics snapshot={connected ? snapshot : null} /></Guard>}
    </details>
  </main>
}
