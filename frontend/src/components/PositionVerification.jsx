import { useEffect, useMemo, useState } from 'react'
import { MESSAGE_FIELD_RENDER_HOLDBACK_US, selectMessageFieldEvents } from '../utils/messageField'
import { assessReply, residualTiming, verificationStats, verificationWindow } from '../utils/verification'
import VerificationField from './VerificationField'
import styles from './PositionVerification.module.css'

const SECOND = 1e6
const LIMIT = 120 * SECOND
const EMPTY = []
const NO_MODELS = []
const REPLY_STATUS = {
  unique: 'One matching beam', ambiguous: 'Multiple matching beams',
  miss: 'No matching beam', unassessed: 'Unassessed',
}
const degrees = value => Number.isFinite(value) ? value.toFixed(1) + '°' : '—'
const signedDegrees = value => Number.isFinite(value) && value > 0 ? '+' + degrees(value) : degrees(value)

// Keep model revisions by receiver time, including periods without a usable list.
// Replaying old replies with today's site or phase would change their attribution.
function useRecording(view, radars, receiver, confirmedCount) {
  const [history, setHistory] = useState([])
  const [stale, setStale] = useState(false)
  useEffect(() => {
    if (!view.nowUs) return
    setStale(false)
    const timer = setTimeout(() => setStale(true), 2000)
    return () => clearTimeout(timer)
  }, [view.nowUs])
  useEffect(() => {
    if (!view.nowUs) return
    setHistory(previous => {
      const last = previous.at(-1)
      const reset = !last || view.nowUs < last.start
      const losses = (view.skipped ?? 0) + (view.sampledOut ?? 0)
      const gap = losses > (last?.losses ?? 0)
      if (!reset && !gap && last.radars === radars && last.receiver === receiver && last.confirmedCount === confirmedCount) return previous
      const next = reset ? [] : previous.slice()
      while (next.length > 1 && next[1].start < view.nowUs - LIMIT - SECOND) next.shift()
      next.push({
        start: reset ? view.events[0]?.arrival_us ?? view.nowUs : view.nowUs,
        backfill: reset && view.events.length ? view.nowUs : null,
        radars, receiver, confirmedCount, gap, losses,
      })
      return next
    })
  }, [view, radars, receiver, confirmedCount])
  return { history, stale }
}

function Inspection({ event }) {
  if (!event) return <p>Point at a reply or focus the field and use the arrow keys to inspect it.</p>
  return (
    <div aria-live="polite">
      <strong>{event.icao || 'Unknown aircraft'} · {REPLY_STATUS[event.status]}</strong>
      <p>Receiver time {(event.arrival_us / SECOND).toFixed(4)} s</p>
      {event.comparisons.map(({ radar, predicted, observed, error }) => (
        <p key={radar.id}>Radar {radar.label} · predicted {degrees(predicted)} · observed {degrees(observed)} · residual {signedDegrees(error)} ({residualTiming(error)})</p>
      ))}
    </div>
  )
}

export default function PositionVerification({ iid, radars, receiver, view, modelsAvailable, confirmedCount, capacity }) {
  const { history, stale } = useRecording(view, modelsAvailable ? radars : NO_MODELS, receiver, confirmedCount)
  const [paused, setPaused] = useState(null)
  const [offset, setOffset] = useState(0)
  const [playback, setPlayback] = useState(null)
  const [trail, setTrail] = useState('3')
  const [mode, setMode] = useState('radar')
  const [selected, setSelected] = useState('')
  const [centred, setCentred] = useState(false)
  const [inspection, setInspection] = useState(null)
  const [tolerance, setTolerance] = useState(6)
  const source = paused?.view ?? view
  const revisions = paused?.history ?? history
  const end = Math.max(0, source.nowUs - MESSAGE_FIELD_RENDER_HOLDBACK_US)
  const start = Math.min(end, Math.max(0, end - LIMIT, revisions[0]?.start ?? end,
    source.events.length >= capacity ? source.events[0].arrival_us : 0))
  const nowUs = paused ? Math.max(start, end - offset) : end
  const model = revisions.findLast(item => item.start <= nowUs)
    ?? (!paused && revisions[0]?.backfill ? revisions[0] : null)
  const sites = model?.radars ?? EMPTY
  const total = model?.confirmedCount ?? 0
  const radar = sites.find(item => String(item.id) === selected)
  const focus = radar ?? (sites.length === 1 ? sites[0] : null)
  const period = focus?.beam?.periodUs ?? focus?.periodS * SECOND
  const rotations = Number.isFinite(period) && period > 0
  const duration = trail.startsWith('r') && !rotations ? '3' : trail
  const trailUs = duration.startsWith('r') ? period * Number(duration.slice(1)) : Number(duration) * SECOND
  const shown = useMemo(() => radar ? [radar] : sites, [radar, sites])

  useEffect(() => {
    if (!playback) return
    const wall = performance.now()
    const timer = setInterval(() => {
      const remaining = playback.offset - (performance.now() - wall) * 1000
      setOffset(Math.max(0, remaining))
      if (remaining <= 0) setPlayback(null)
    }, 50)
    return () => clearInterval(timer)
  }, [playback])
  useEffect(() => {
    if (paused && view.nowUs < paused.view.nowUs) {
      setPaused(null)
      setPlayback(null)
    }
  }, [view.nowUs, paused])

  // Cache the geometry per immutable ring entry. A threshold change only affects the display.
  const assess = useMemo(() => {
    const cache = new WeakMap()
    return (event, revision) => {
      const cached = cache.get(event)
      if (cached && cached.revision === revision) return cached.reply
      const reply = assessReply(event, revision?.radars, revision?.receiver, tolerance)
      cache.set(event, { revision, reply })
      return reply
    }
  }, [tolerance])

  const { events, summary, singleListed } = useMemo(() => {
    const rows = selectMessageFieldEvents({
      events: source.events, renderNowUs: nowUs, persistenceUs: Math.max(60 * SECOND, trailUs),
      trafficFilter: 'df11', iidFilter: iid,
    })
    return verificationWindow({
      rows, revisions, start, nowUs, trailUs, focus, isolate: radar && sites.length > 1, assess,
    })
  }, [source.events, nowUs, trailUs, start, revisions, assess, focus, radar, sites])
  // Stage the holdback window for per-frame release. It must not contribute
  // to the packet-time totals or appear when scrubbing a paused recording.
  const fieldEvents = useMemo(() => {
    if (paused || stale || !shown.some(site => site.beam)) return events
    const rows = selectMessageFieldEvents({
      events: source.events, renderNowUs: source.nowUs, persistenceUs: MESSAGE_FIELD_RENDER_HOLDBACK_US,
      trafficFilter: 'df11', iidFilter: iid,
    }).filter(row => row.arrival_us > nowUs)
    const staged = verificationWindow({
      rows, revisions, start, nowUs: source.nowUs, trailUs: MESSAGE_FIELD_RENDER_HOLDBACK_US,
      focus, isolate: radar && sites.length > 1, assess,
    })
    return events.concat(staged.events)
  }, [events, paused, stale, shown, source, iid, nowUs, revisions, start, focus, radar, sites, assess])
  const bins = useMemo(() => {
    const result = [0, 0, 0, 0]
    for (const reply of summary) {
      if (!reply.match) continue
      const error = Math.abs(reply.match.error)
      result[error <= 1 ? 0 : error <= 3 ? 1 : error <= 6 ? 2 : 3]++
    }
    return result
  }, [summary])
  const stats = useMemo(() => singleListed ? verificationStats(summary) : null, [singleListed, summary])
  const beamCounts = useMemo(() => {
    const counts = new Map()
    for (const event of events) {
      if (event.status !== 'unique') continue
      const id = event.match.radar.id
      counts.set(id, (counts.get(id) ?? 0) + 1)
    }
    return counts
  }, [events])
  const count = status => events.filter(event => event.status === status).length
  const aircraft = new Set(events.map(event => event.icao).filter(Boolean)).size
  const drawable = events.filter(e => centred && focus
    ? Number.isFinite(e.latitude) && Number.isFinite(e.longitude)
    : Number.isFinite(e.range_nm) && Number.isFinite(e.bearing_deg)).length
  const synced = sites.filter(r => r.beam?.usable).length
  const retained = (end - start) / SECOND
  const seconds = Math.min(60, (nowUs - start) / SECOND)
  const gap = revisions.some(item => item.gap && item.start >= start && item.start <= nowUs)
  const isolation = radar && sites.length > 1
  const showNearestBeam = !singleListed && ((total > 1 && sites.length > 0) || summary.some(event => event.match))

  return (
    <div className={styles.panel}>
      <div className={styles.toolbar}>
        <label>Radar<select value={radar ? selected : ''} onChange={e => { setSelected(e.target.value); setInspection(null) }}>
          <option value="">All radars</option>
          {sites.map(r => <option key={r.id} value={r.id}>Radar {r.label}</option>)}
        </select></label>
        <label>Centre<select value={centred && focus ? 'radar' : 'receiver'} onChange={e => setCentred(e.target.value === 'radar')}>
          <option value="receiver">Receiver</option><option value="radar" disabled={!focus}>Radar</option>
        </select></label>
        <label>Colour<select value={mode} onChange={e => setMode(e.target.value)}>
          <option value="radar">Radar</option><option value="timing">Timing error</option><option value="agreement">Agreement</option>
        </select></label>
        <label>Trail<select value={duration} onChange={e => setTrail(e.target.value)}>
          <option value="3">3 seconds</option><option disabled={!rotations} value="r1">1 rotation</option>
          <option disabled={!rotations} value="r5">5 rotations</option><option value="30">30 seconds</option><option value="120">2 minutes</option>
        </select></label>
        <label>Tolerance<select value={tolerance} onChange={e => { setTolerance(Number(e.target.value)); setInspection(null) }}>
          {[1, 3, 6, 10, 15].map(n => <option key={n} value={n}>±{n}°</option>)}
        </select></label>
        <button disabled={!end} onClick={() => {
          setPaused(paused ? null : { view, history })
          setPlayback(null)
          setOffset(0)
          setInspection(null)
        }}>{paused ? 'Return to live' : 'Pause'}</button>
      </div>
      {paused && <div className={styles.scrub}>
        <button onClick={() => {
          const from = offset || end - start
          setOffset(from)
          setPlayback(playback ? null : { offset: from })
        }}>{playback ? 'Stop' : 'Replay'}</button>
        <input aria-label="Replay position" type="range" min={0} max={end - start} step={1000}
          value={end - start - offset} onChange={e => { setPlayback(null); setOffset(end - start - Number(e.target.value)) }} />
        {(offset / SECOND).toFixed(1)} s before pause
      </div>}
      <div className={styles.layout}>
        <VerificationField events={fieldEvents} radars={shown} receiver={model?.receiver} nowUs={nowUs}
          trailUs={trailUs} liveView={paused || stale ? null : view} centreId={centred && focus ? String(focus.id) : ''}
          mode={mode} onInspect={setInspection} />
        <aside>
          <section>
            <h4>{paused ? 'Replay · header stays live' : stale ? 'Feed stalled' : !end ? 'Connecting' : 'Live DF11'}</h4>
            <p>{retained.toFixed(1)} s retained · {sites === NO_MODELS ? 'Radar data unavailable' : !total ? 'No confirmed radars' : synced + ' of ' + total + ' radars synced'}</p>
            {source.events.length >= capacity && <p role="status">Buffer full · oldest replies removed</p>}
            {gap && <p role="status">Some replies were skipped or sampled.</p>}
            {!model?.receiver || !synced ? <p role="status">No comparison available for new replies.</p>
              : synced < total && <p role="status">Partial coverage · only synced beams assessed.</p>}
            {sites !== NO_MODELS && total > sites.length && <p role="status">{total - sites.length} confirmed radars outside this comparison.</p>}
            {sites.length > 0 && <ul className={styles.radarLegend} aria-label="Listed radars" tabIndex={0}>
              {sites.map(r => <li key={r.id}><b style={{ color: r.colour }}>● Radar {r.label}</b> · {r.periodS?.toFixed(3) ?? '—'} s
 {r.beam?.model && ' · model'}{!r.beam?.usable && ` · no usable ${r.beam?.model ? 'model' : 'sync'}`} · {beamCounts.get(r.id) ?? 0} single-beam matches</li>)}
            </ul>}
          </section>
          <section>
            <h4>Trail · {(Math.min(nowUs - start, trailUs) / SECOND).toFixed(1)} s</h4>
            <p>{events.length} replies · {aircraft} aircraft</p>
            {sites.length > 1 && mode !== 'radar' && <p>Colour uses the nearest usable beam. Multiple matches stay marked.</p>}
            {isolation && <p>Only replies within tolerance of Radar {radar.label}. Ambiguous replies retain all candidates.</p>}
            {drawable < events.length && <p>{events.length - drawable} without a position</p>}
            {['unique', 'ambiguous', 'miss', 'unassessed'].map((key, i) => <div className={styles.row} key={key}>
              {['One beam', 'Multiple beams', 'Outside tolerance', 'Unassessed'][i]}<strong>{count(key)}</strong>
            </div>)}
          </section>
          <section>
            <h4>Agreement · last 60 s</h4>
            <p>{seconds.toFixed(1)} s available · {summary.length} DF11 replies for this code</p>
            {revisions[0]?.backfill && nowUs - revisions[0].backfill < 60 * SECOND &&
              <p>Initial replies use the first available model. Later replies retain the model recorded at arrival.</p>}
            {singleListed && <p>The models used for these replies listed one confirmed radar. Replies are not independently attributed; other radars may share this code.</p>}
            {stats ? <>
              <p>{summary.filter(e => e.match).length} compared to the listed beam, including misses{rotations && ' · ' + (seconds * SECOND / period).toFixed(1) + ' rotations elapsed'}</p>
              {stats.shares.map((share, i) => <div className={styles.row} key={i}>
                ±{[1, 3, 6][i]}° <meter min={0} max={1} value={share} /> {(100 * share).toFixed(1)}%
              </div>)}
              <p>Median |error| {degrees(stats.medianAbs)} · p95 {degrees(stats.p95)} · signed bias {signedDegrees(stats.bias)}</p>
            </> : showNearestBeam ? <>
              <p>Nearest usable beam · absolute error</p>
              {bins.map((n, i) => <div className={styles.row} key={i}>
                <span>{['≤1°', '1–3°', '3–6°', '>6°'][i]}</span>
                <meter min={0} max={Math.max(1, ...bins)} value={n} /> {n}
              </div>)}
              <p>These counts compare replies with the nearest usable listed beam; they cannot establish per-radar accuracy.</p>
            </> : <p>No replies assessed against a usable beam in this window.</p>}
            <p>Signed residual: observed minus predicted bearing. Negative means late; positive means early for a clockwise beam (except 180°).</p>
          </section>
          <section><h4>Reply inspection</h4><Inspection event={inspection} /></section>
        </aside>
      </div>
    </div>
  )
}
