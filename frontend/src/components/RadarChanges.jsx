import { useState } from 'react'
import { useRadarEvents } from '../hooks/useRadarEvents'
import { useRadarTracks } from '../hooks/useRadarTracks'
import { attentionItems, hours } from '../utils/radarOverview'
import { describeEvent, eventSubject, formatEventTime, recentEvents } from '../utils/radarHistory'
import { openRadar } from '../utils/address'
import pageStyles from '../pages/RadarPage.module.css'

const TERMS = [
  ['Code (II or SI)', 'The number a radar puts in its interrogations and aircraft send back. Several radars can share one.'],
  ['Sync', 'Whether the dashboard knows where the beam points now. Locked: confirmed by recent replies. Holding: no recent replies, carrying on. Acquiring: not yet reliable. Searching: not known yet. Fewer radars lock when traffic is light, such as at night.'],
  ['Fit', "One estimate of a radar's location."],
  ['Uncertainty', "Half of the recent fits are within this distance of each other's middle."],
  ['Pin', 'A location you set by hand. It is used instead of the estimate.'],
  ['Possible', 'Fewer than three fits so far.'],
]

const RECENT_SHOWN = 10

// The last week of the radar change history, newest first. A radar still listed opens on click.
function RecentChanges({ radars }) {
  const { events, failed } = useRadarEvents()
  const [all, setAll] = useState(false)
  const now = Date.now() / 1000
  const recent = recentEvents(events, now)
  const listed = new Set((radars ?? []).map(radar => radar.id))
  const shown = all ? recent : recent.slice(0, RECENT_SHOWN)
  return (
    <details className={pageStyles.recentChanges}>
      <summary>
        {`Recent changes, last 7 days${events ? ` (${recent.length})` : ''}`}
        {failed && <span className={pageStyles.overviewNotice}>{' · could not load'}</span>}
      </summary>
      {events && recent.length === 0 && <div className={pageStyles.cardSub}>None.</div>}
      {shown.length > 0 && (
        <ul className={pageStyles.attentionList}>
          {shown.map(event => {
            const subject = eventSubject(event)
            return (
              <li key={event.id}>
                <span className={pageStyles.eventTime}>{formatEventTime(event.ts, now)}</span>
                {subject && (listed.has(event.radar_id)
                  ? <button type="button" onClick={() => openRadar(event.radar_id, true)}><strong>{subject}</strong></button>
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
// line of small buttons, longest quiet first.
function Attention({ items }) {
  const rows = items.filter(item => item.kinds.includes('pin'))
  const quiet = items.filter(item => !item.kinds.includes('pin'))
  if (items.length === 0) return null
  return (
    <ul className={pageStyles.attentionList}>
      {rows.map(item => (
        <li key={item.id}>
          <button type="button" onClick={() => openRadar(item.id, true)}>
            <strong>{item.label}</strong>{item.note && <span>{` ${item.note}`}</span>}
          </button>
          <span>{item.texts.join(' ')}</span>
        </li>
      ))}
      {quiet.length > 0 && (
        <li>
          <span className={pageStyles.attentionKind}>{`Not located for over a day (${quiet.length}):`}</span>
          <span className={pageStyles.attentionChips}>
            {quiet.map(item => (
              <button key={item.id} type="button" onClick={() => openRadar(item.id, true)}>
                <strong>{item.label}</strong>{` ${hours(item.quietS)}`}
              </button>
            ))}
          </span>
        </li>
      )}
    </ul>
  )
}

/** The radars that need a look, what changed lately, and the words the page uses. */
export default function RadarChanges() {
  const { radars } = useRadarTracks()
  const items = attentionItems(radars, Date.now() / 1000)
  return (
    <section className={pageStyles.card} data-panel="changes" aria-labelledby="radar-changes-title">
      <h2 id="radar-changes-title" className={pageStyles.cardTitle}>To check and recent changes</h2>
      {radars && items.length === 0 && <p className={pageStyles.cardSub}>Nothing to check.</p>}
      <Attention items={items} />
      <RecentChanges radars={radars} />
      <details className={pageStyles.overviewTerms}>
        <summary>Terms</summary>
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
