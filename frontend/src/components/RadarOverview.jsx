import { useState } from 'react'
import { useRadarCodes } from '../hooks/useRadarCodes'
import { useRadarEvents } from '../hooks/useRadarEvents'
import { useRadarTracks } from '../hooks/useRadarTracks'
import { hours, summariseOverview } from '../utils/radarOverview'
import { SYNC_STATES } from '../utils/radarTiming'
import { describeEvent, eventSubject, formatEventTime, recentEvents } from '../utils/radarHistory'
import pageStyles from '../pages/RadarPage.module.css'

function Stat({ value, label, children }) {
  return (
    <div className={pageStyles.overviewStat}>
      <div className={pageStyles.overviewValue}>{value ?? '—'}</div>
      <div className={pageStyles.overviewLabel}>{label}</div>
      {children && <div className={pageStyles.overviewDetail}>{children}</div>}
    </div>
  )
}

// Plain-English meanings of the words the radar page uses.
const TERMS = [
  ['Code (II/SI)', 'The interrogator identifier a Mode S radar puts in its interrogations, which aircraft echo in their DF11 replies: II-1 to II-15 (Interrogator Identifier) or SI-1 to SI-63 (Surveillance Identifier). II-0 means no identifiable interrogator. Several radars can share one code. Hover a code for the raw DF11 value.'],
  ['ICAO address', "An aircraft's 24-bit address, shown in hex."],
  ['Burst', "A run of one aircraft's replies close together: the radar's beam passing over it."],
  ['Period', 'The time a radar takes for one full turn, in seconds.'],
  ['Phase', 'Where in its turn a radar is: which way its beam points at a given moment.'],
  ['Sync', "Whether the dashboard knows where a radar's beam points now. Locked: recent replies confirm it. Holding: too few recent replies, so it carries on from the last good timing. Acquiring: it has a timing that replies do not confirm yet. Searching: no timing yet. No data: nothing reported lately."],
  ['Fit', "One estimate of a radar's place and period from the site search, made from bursts collected over a span of time."],
  ['Fitted place', "The centre of all a radar's usable fits, each weighted by how well it resolves the place, so that a stray fit counts for little. With too few recorded fits it is the median of the recent ones."],
  ['Spread', 'The median distance of the recent fits from their own median: how far one fit tends to fall from the rest.'],
  ['Pin', 'Where the radar was found on satellite imagery, set by hand. It is the reference the fits are checked against.'],
  ['Timing reference', "The place a radar's sync measures from when it is used: its pin, or its fitted place if it has no pin. Conflicting fits are flagged for review."],
  ['Tentative', 'A radar with only one or two usable fits so far. It is confirmed at its third.'],
  ['Residual', 'The difference between when a reply came and when the timing model expected it. 1 ms is a fraction of a degree of the sweep.'],
  ['ppm', 'Parts per million: 1 ppm of a 4.8 s period is about 5 µs.'],
]

const RECENT_SHOWN = 10

// The last week of the radar change history, newest first. A radar still listed opens on click.
function RecentChanges({ radars, onOpenRadar }) {
  const { events, failed } = useRadarEvents()
  const [all, setAll] = useState(false)
  const now = Date.now() / 1000
  const recent = recentEvents(events, now)
  const listed = new Set((radars ?? []).map(radar => radar.id))
  const shown = all ? recent : recent.slice(0, RECENT_SHOWN)
  return (
    <details className={pageStyles.recentChanges}>
      <summary className={pageStyles.overviewLabel}>
        {`Recent changes, last 7 days${events ? ` (${recent.length})` : ''}`}
        {failed && <span className={pageStyles.overviewNotice}>{' · could not be read just now'}</span>}
      </summary>
      {events && recent.length === 0 && <div className={pageStyles.overviewDetail}>None recorded in the last 7 days.</div>}
      {shown.length > 0 && (
        <ul className={pageStyles.attentionList}>
          {shown.map(event => {
            const subject = eventSubject(event)
            return (
              <li key={event.id}>
                <span className={pageStyles.eventTime}>{formatEventTime(event.ts, now)}</span>
                {subject && (listed.has(event.radar_id)
                  ? <button type="button" onClick={() => onOpenRadar({ id: event.radar_id })} title={`Open radar ${subject} in the Radars panel`}><strong>{subject}</strong></button>
                  : <strong>{subject}</strong>)}
                <span>{describeEvent(event)}</span>
              </li>
            )
          })}
        </ul>
      )}
      {recent.length > RECENT_SHOWN && (
        <button type="button" className={pageStyles.linkButton} onClick={() => setAll(!all)}>
          {all ? 'Show the latest 10' : `Show all ${recent.length}`}
        </button>
      )}
    </details>
  )
}

// What needs a look: pins the fits disagree with get a row each; radars only gone quiet share one
// line of small buttons, longest quiet first, each with its full reason on hover.
function Attention({ items, onOpenRadar }) {
  const rows = items.filter(item => item.kinds.includes('pin'))
  const quiet = items.filter(item => !item.kinds.includes('pin'))
  if (items.length === 0) return null
  return (
    <ul className={pageStyles.attentionList}>
      {rows.map(item => (
        <li key={item.id}>
          <button type="button" onClick={() => onOpenRadar(item)} title={`Open radar ${item.label}${item.note ? ` (${item.note})` : ''} in the Radars panel`}>
            <strong>{item.label}</strong>{item.note && <span>{` ${item.note}`}</span>}
          </button>
          <span>{item.texts.join(' ')}</span>
        </li>
      ))}
      {quiet.length > 0 && (
        <li>
          <span className={pageStyles.attentionKind}>{`No usable fit for a day (${quiet.length}):`}</span>
          <span className={pageStyles.attentionChips}>
            {quiet.map(item => (
              <button key={item.id} type="button" onClick={() => onOpenRadar(item)} title={`${item.label}${item.note ? ` (${item.note})` : ''}: ${item.texts.join(' ')}`}>
                <strong>{item.label}</strong>{` ${hours(item.quietS)}`}
              </button>
            ))}
          </span>
        </li>
      )}
    </ul>
  )
}

// The page's overview: what is heard, what is found and how it is tracked, and the few radars
// that need a look. onOpenRadar opens one in the Radars panel.
export default function RadarOverview({ onOpenRadar }) {
  const { codes, failed: codesFailed } = useRadarCodes()
  const { radars, failed: radarsFailed } = useRadarTracks()
  const summary = summariseOverview(codes, radars, Date.now() / 1000)
  const unread = [codesFailed && 'the codes', radarsFailed && 'the list of radars'].filter(Boolean)
  const { sync, traffic } = summary
  return (
    <section className={pageStyles.card} data-panel="overview" aria-label="Overview">
      <div className={pageStyles.cardHeader}>
        <div>
          <div className={pageStyles.cardTitle}>Overview</div>
          <div className={pageStyles.sectionLead}>
            Codes and aircraft are counted over the last 5 minutes; radars, pins and sync are as last reported.
          </div>
        </div>
      </div>
      {unread.length > 0 && (
        <div className={pageStyles.overviewNotice} role="status">
          {`${unread.join(' and ')} could not be read just now, so some figures below are from an earlier read or missing.`.replace(/^./, c => c.toUpperCase())}
        </div>
      )}
      <div className={pageStyles.overviewStats}>
        <Stat value={summary.codes?.heard} label="codes heard">
          {summary.codes && `${summary.codes.withRadars} with radars found · ${summary.codes.tentativeOnly} with tentative ones only · ${summary.codes.background} with none`}
          {summary.codes?.silent > 0 && ` · ${summary.codes.silent} more known but not heard in 5 min`}
        </Stat>
        <Stat value={summary.radars?.confirmed} label="confirmed radars">
          {summary.radars && `plus ${summary.radars.tentative} tentative · ${summary.radars.pinned} pinned, ${summary.radars.pinsWithin} of them within 5 km of their fitted place${summary.radars.pinsClear ? ` · ${summary.radars.pinsClear} with fits sitting clear of the pin` : ''}`}
        </Stat>
        <Stat value={sync?.locked} label="radars locked">
          {sync && Object.entries(sync).filter(([state, n]) => state !== 'locked' && n > 0).map(([state, n]) => `${n} ${SYNC_STATES[state].label.toLowerCase()}`).join(' · ')}
          {traffic && (
            <div title="Sync follows traffic: with few aircraft a radar's sweep is seen too rarely to stay locked, so at night most radars hold or drop out for hours. That is expected, not a fault.">
              {`Their codes hear ${traffic.least}–${traffic.most} aircraft each (median ${traffic.median}).`}
            </div>
          )}
        </Stat>
        <Stat value={codes && radars ? summary.attention.length : null} label={summary.attention.length === 1 ? 'radar needs a look' : 'radars need a look'}>
          Pins the fits disagree with, and radars without a usable fit for a day. Sync is not listed: it follows traffic.
        </Stat>
      </div>
      <Attention items={summary.attention} onOpenRadar={onOpenRadar} />
      <RecentChanges radars={radars} onOpenRadar={onOpenRadar} />
      <details className={pageStyles.overviewTerms}>
        <summary>Terms used on this page</summary>
        <dl>
          {TERMS.map(([term, meaning]) => (
            <div key={term}>
              <dt>{term}</dt>
              <dd>{meaning}</dd>
            </div>
          ))}
        </dl>
      </details>
    </section>
  )
}
