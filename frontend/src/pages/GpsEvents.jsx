import { Fragment } from 'react'
import { RequestState } from '../components/RequestState'
import { useUrlState } from '../hooks/useUrlState'
import { wholeNumber } from '../utils/address'
import { duration, fmtDuration, timestamp, utcClock } from '../utils/events'
import { fmtAlt } from '../utils/format'
import { formatOperator } from '../utils/formatOperator'
import { eventsDuring, gpsLoss, gpsOutcome, gpsPlace, watchedSince } from '../utils/gpsEvents'
import { utcDay } from '../utils/trafficProfile'
import styles from './EventsPage.module.css'

function Drops({ drops, onSelectIcao }) {
  return <div className={styles.detail}>
    <table aria-label="Aircraft affected">
      <thead><tr><th>Aircraft</th><th>From</th><th>Duration</th><th>Altitude</th><th>What happened</th><th>Then</th></tr></thead>
      <tbody>{drops.map(drop => <tr key={drop.icao + drop.ts} className={styles.drop}>
        <td><button className={styles.aircraft} title="Open aircraft"
          onClick={() => onSelectIcao?.({ icao: drop.icao, visitTs: drop.ts })}>
          {drop.icao}<small>{[drop.registration, drop.type_code, formatOperator(drop.operator)].filter(Boolean).join(' · ')}</small>
        </button></td>
        <td data-label="From">{utcClock(drop.ts)}</td>
        <td data-label="Duration">{fmtDuration(duration(drop))}</td>
        <td data-label="Altitude">{fmtAlt(drop.altitude)}</td>
        <td data-label="What happened">{gpsLoss(drop)}</td>
        <td data-label="Then">{gpsOutcome(drop)}</td>
      </tr>)}</tbody>
    </table>
  </div>
}

/** Times when several aircraft near each other lost their GPS. */
export default function GpsEvents({ resource, start, interval, onSelectIcao }) {
  const [open, setOpen] = useUrlState('gps-open', null, wholeNumber)
  const data = resource.data
  const events = data && eventsDuring(data.events, interval)
  if (data && !data.recording && !data.events.length) return null
  const since = data && watchedSince(data.since, start)
  return <section id="gps" className={styles.history}>
    <div className={styles.toolbar}>
      <h2>Possible GPS interference <span>{data ? events.length : '—'}</span></h2>
    </div>
    <p>Shown when three or more aircraft near each other lose their GPS within a few minutes.{since && ' ' + since}
      {data && !data.recording && ' Not watching now: this needs the raw Beast stream.'}</p>
    <RequestState resource={resource} name="GPS interference" />
    {data && !events.length && <div className={styles.empty}>No events in this period.</div>}
    {events?.length > 0 && <table aria-label="Possible GPS interference">
      <thead><tr><th>Began</th><th>Aircraft</th><th>Around</th><th>Duration</th><th>Status</th><th>Details</th></tr></thead>
      <tbody>{events.map(event => {
        const shown = open === event.id
        const toggle = () => setOpen(shown ? null : event.id)
        return <Fragment key={event.id}>
          <tr className={styles.entry} onClick={toggle} data-open={shown}>
            <td><time>{utcDay(event.ts)} <small>{utcClock(event.ts)}</small></time></td>
            <td data-label="Aircraft">{event.aircraft}</td>
            <td data-label="Around">{gpsPlace(event)}</td>
            <td data-label="Duration">{fmtDuration(duration(event))}</td>
            <td data-label="Status" className={event.active ? styles.good : ''}>{event.active ? 'Active' : 'Over'}</td>
            <td><button aria-expanded={shown} aria-label={'Details for ' + timestamp(event.ts)}
              onClick={e => { e.stopPropagation(); toggle() }}>{shown ? 'Close −' : 'Details +'}</button></td>
          </tr>
          {shown && <tr><td colSpan={6}><Drops drops={event.drops} onSelectIcao={onSelectIcao} /></td></tr>}
        </Fragment>
      })}</tbody>
    </table>}
  </section>
}
