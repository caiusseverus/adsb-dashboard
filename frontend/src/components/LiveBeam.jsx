import { useMemo } from 'react'
import VerificationField from './VerificationField'
import { TONES } from './RadarTable'
import { useBeamRecording } from '../hooks/useBeamRecording'
import { useTimingEventBuffer } from '../hooks/useTimingEventBuffer'
import { useTimingEventStream } from '../hooks/useTimingEventStream'
import { MESSAGE_FIELD_RENDER_HOLDBACK_US, selectMessageFieldEvents } from '../utils/messageField'
import { codeRadars } from '../utils/radarList'
import { understanding } from '../utils/radarUnderstanding'
import { aircraftByRadar, assessReply, liveCounts, verificationWindow } from '../utils/verification'
import { codeName } from '../utils/codeName'
import { cssColour } from '../utils/theme'
import styles from './LiveBeam.module.css'

const SECOND = 1e6
const TRAIL_US = 12 * SECOND // a turn of the slowest radars, so that the range shown settles
const NONE = []
const ENOUGH = 20 // replies in a minute before their share says anything about the beam

// The replies on a code as they arrive, each compared with the beam of every radar located on it.
function useCodeReplies({ iid, radars, current, receiver }) {
  const sites = useMemo(() => codeRadars(radars, iid), [radars, iid])
  const packet = useTimingEventStream({ iid, df11Only: true, messageField: true })
  const view = useTimingEventBuffer(packet, 61 * SECOND)
  const { history, stale } = useBeamRecording(view, current ? sites : NONE, receiver, sites.length)
  const assess = useMemo(() => {
    const cache = new WeakMap()
    return (event, revision) => {
      const kept = cache.get(event)
      if (kept && kept.revision === revision) return kept.reply
      const reply = assessReply(event, revision?.radars, revision?.receiver)
      cache.set(event, { revision, reply })
      return reply
    }
  }, [])
  const { events, summary } = useMemo(() => {
    const rows = selectMessageFieldEvents({
      events: view.events, renderNowUs: view.nowUs, persistenceUs: 60 * SECOND, trafficFilter: 'df11', iidFilter: iid,
    })
    return verificationWindow({ rows, revisions: history, start: 0, nowUs: view.nowUs, trailUs: TRAIL_US, assess })
  }, [view, history, iid, assess])
  return { sites, view, stale, events, summary }
}

// shown: the radars whose beams are drawn. A reply takes the colour of the one whose beam it is in.
function Field({ replies, shown, receiver, centreId, problem }) {
  const { view, stale, events } = replies
  const coloured = useMemo(() => {
    const colours = new Map(shown.map(site => [site.id, site.colour]))
    return events.map(event => ({ ...event, colour: colours.get(event.candidates[0]?.radar.id) }))
  }, [events, shown])
  const said = !view.nowUs ? 'Connecting…' : stale ? 'No new data from the receiver.' : problem
  return (
    <div className={styles.field}>
      <VerificationField simple mode="given" events={coloured} radars={shown} receiver={receiver}
        nowUs={Math.max(0, view.nowUs - MESSAGE_FIELD_RENDER_HOLDBACK_US)} trailUs={TRAIL_US}
        liveView={stale ? null : view} centreId={centreId} />
      {said && <p className={styles.problem} role="status">{said}</p>}
    </div>
  )
}

const NOTE = 'Each dot is an aircraft’s reply, shown as it arrives. Dots should light up as the beam passes; if they appear elsewhere, the timing is wrong.'

function Check({ label, tone, children }) {
  return (
    <li>
      <span aria-hidden="true" style={{ color: TONES[tone] }}>{tone === 'good' ? '✓' : tone === 'warn' ? '!' : '–'}</span>
      <strong>{label}</strong>
      <span>{children}</span>
    </li>
  )
}

/**
 * One radar at work, in the middle: its beam turning, each reply lighting up as it arrives, and how
 * well the radar is understood. radars: the page's list; current: whether it is up to date. Give it
 * and LiveCode a key of the code: they hold that code's replies.
 */
export default function LiveBeam({ radar, radars, current, receiver, now }) {
  const { iid } = radar
  const replies = useCodeReplies({ iid, radars, current, receiver })
  const { sites, summary } = replies
  const colour = cssColour('--select', '#f0883e') // as the open radar on the map
  const shown = useMemo(() => sites.filter(site => site.id === radar.id).map(site => ({ ...site, colour })), [sites, radar.id, colour])
  const beam = shown[0]?.beam
  const counts = useMemo(() => liveCounts(summary, radar.id), [summary, radar.id])
  // Only where no other radar is located on the code: there the replies should be this one's.
  const alone = sites.length === 1 && counts.compared >= ENOUGH
  const offBeam = alone && counts.share < 0.5
  const known = understanding(radar, now, offBeam)
  const answered = !counts.aircraft ? (beam?.usable ? 'No aircraft in the last minute' : 'Not known until its beam is')
    : `${counts.aircraft} aircraft in the last minute, as its beam passed them${alone ? ` (${Math.round(100 * counts.share)}% of replies on code ${codeName(iid)})` : ''}`
  return (
    <section className={styles.live} aria-label="Live beam">
      <p className={styles.verdict} style={{ color: TONES[known.tone] }}>
        <span className={styles.bar} aria-hidden="true">{[1, 2, 3].map(step => <i key={step} data-on={step <= known.level || undefined} />)}</span>
        {known.title}
      </p>
      <Field replies={replies} shown={shown} receiver={receiver} centreId={String(radar.id)}
        problem={beam ? null : 'The beam appears here once its timing is known.'} />
      <ul className={styles.key}>
        <li><i style={{ background: colour }} /> In this radar’s beam</li>
        <li><i className={styles.other} /> {sites.length > 1 ? 'Another radar, or unexplained' : 'Unexplained'}</li>
        <li><i className={styles.receiver} /> Receiver</li>
      </ul>
      <p className={styles.note}>{NOTE}</p>
      <ul className={styles.checks}>
        <Check label="Location" tone={known.place.tone}>{known.place.text}</Check>
        <Check label="Beam" tone={known.beam.tone}>{known.beam.label}. {known.beam.text}</Check>
        <Check label="Answers" tone={offBeam ? 'warn' : counts.aircraft ? 'good' : 'none'}>{answered}</Check>
      </ul>
    </section>
  )
}

/** Every radar located on a code at once, around the receiver, each beam turning from where its radar stands. */
export function LiveCode({ iid, radars, current, receiver, onOpen }) {
  const replies = useCodeReplies({ iid, radars, current, receiver })
  const { sites, summary } = replies
  const names = useMemo(() => new Map((radars ?? []).map(radar => [radar.id, radar.pin?.note])), [radars])
  const { aircraft, several } = useMemo(() => aircraftByRadar(summary), [summary])
  return (
    <section className={styles.live} aria-label="Live beams">
      <Field replies={replies} shown={sites} receiver={receiver} centreId=""
        problem={!receiver ? 'Set the receiver position to see this.' : sites.length ? null : 'No radar located on this code yet.'} />
      <ul className={styles.key}>
        <li><i className={styles.other} /> Unexplained</li>
        <li><i className={styles.receiver} /> Receiver</li>
        {sites.length > 0 && <li><i className={styles.beyond} /> Radar beyond the edge</li>}
      </ul>
      <p className={styles.note}>{NOTE}</p>
      {sites.length > 0 && (
        <ul className={styles.radars} aria-label="Radars on this code">
          {sites.map(site => (
            <li key={site.id}>
              <button type="button" onClick={() => onOpen(site.id)} aria-label={`Show radar ${site.label} alone`}>
                <i style={{ background: site.colour }} /> <strong>{site.label}</strong> {names.get(site.id)}
              </button>
              <span style={{ color: TONES[site.sync.tone] }}>{site.sync.label}</span>
              <span>{aircraft.get(site.id) ?? 0} aircraft</span>
            </li>
          ))}
        </ul>
      )}
      {sites.length > 1 && several > 0 && (
        <p>{several} aircraft answered more than one of these radars in the last minute.</p>
      )}
    </section>
  )
}
