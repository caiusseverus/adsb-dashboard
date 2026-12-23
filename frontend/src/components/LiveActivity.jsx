import { useEffect, useRef, useState } from 'react'
import { recentMs, updateActivity } from '../utils/liveActivity'
import WatchReturns from './WatchReturns'
import styles from './LiveActivity.module.css'

function ActivityRow({ event, status, onSelect }) {
  const date = new Date(event.time).toISOString()
  return (
    <button className={styles.row} data-kind={event.kind} onClick={() => onSelect(event.icao)}>
      <strong>{event.kind}</strong>
      {status && <span className={styles.state}>{status}</span>}
      <b>{event.label}</b>
      <span>{event.description}</span>
      <time dateTime={date} title="Dashboard observation time">{date.slice(11, 19)} UTC</time>
    </button>
  )
}

export default function LiveActivity({ frame, entries, live, connected, warning, now, onSelect }) {
  const history = useRef(null)
  const [activity, setActivity] = useState(null)
  const [expanded, setExpanded] = useState(false)
  const [dismissed, setDismissed] = useState(0)

  useEffect(() => {
    const age = frame?.data.receiver?.last_message_age_s
    if (!connected || !Number.isFinite(age) || age >= 10) {
      if (history.current) history.current = { ...history.current, time: -Infinity }
      return
    }
    const next = updateActivity(history.current, frame.data.aircraft, entries, frame.received)
    history.current = next
    // A return already shown inline must not pop up when leaving Live.
    setActivity(live ? { ...next, arrivals: [] } : next)
  }, [connected, frame, entries, live])

  if (!activity) return null
  const active = [...activity.active.values()].sort((a, b) =>
    Number(a.kind === 'ACAS') - Number(b.kind === 'ACAS') || b.time - a.time)
  // Emergencies and ACAS advisories show on every page; what has passed, on Live only.
  const recent = !live ? [] : activity.recent.filter(e => e.time > dismissed && now - e.time < recentMs)
  const returns = !live && <WatchReturns arrivals={activity.arrivals} onSelect={onSelect} />
  if (!active.length && !recent.length) return returns || null

  return <>
    {returns}
    <aside aria-label="Live activity" className={styles.activity}>
      <div role="status" className={styles.active}>
        {active.map(event => <ActivityRow key={event.key} event={event}
          status={warning ? 'Last reported' : 'Active'} onSelect={onSelect} />)}
      </div>
      {recent.length > 0 && (
        <>
          <div className={styles.tools}>
            <strong>Recent activity · {recent.length}</strong>
            {recent.length > 1 && (
              <button aria-expanded={expanded} onClick={() => setExpanded(!expanded)}>
                {expanded ? 'Show latest' : 'Show all'}
              </button>
            )}
            <button onClick={() => setDismissed(activity.time)}>Clear recent</button>
          </div>
          <div className={styles.recent}>
            {recent.slice(0, expanded ? recent.length : 1).map(event =>
              <ActivityRow key={event.key + event.time} event={event} status={event.state} onSelect={onSelect} />)}
          </div>
        </>
      )}
    </aside>
  </>
}
