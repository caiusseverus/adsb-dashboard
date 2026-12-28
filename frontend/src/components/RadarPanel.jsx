import { useEffect, useRef } from 'react'
import { useEachMinute } from '../hooks/useEachMinute'
import { useRadarHistory } from '../hooks/useRadarEvents'
import { formatAgo, formatKm } from '../utils/format'
import { pulseRate } from '../utils/pulsePattern'
import { describePulsePlace, pinDoubted, radarLabel, radarPeriod } from '../utils/radarList'
import { describeEvent, formatEventTime, shownEvents } from '../utils/radarHistory'
import { codeName } from '../utils/codeName'
import { TONES } from './RadarTable'
import LiveBeam from './LiveBeam'
import PulsePattern from './PulsePattern'
import styles from './RadarPanel.module.css'

function History({ radarId, now }) {
  const { events, failed } = useRadarHistory(radarId)
  const shown = events && shownEvents(events)
  return (
    <section className={styles.history} aria-label="History">
      <h4>History</h4>
      {failed && <p role="status">{events ? 'Not updated. Retrying.' : 'Could not load. Retrying.'}</p>}
      {!events && !failed && <p>Loading…</p>}
      {shown?.length === 0 && <p>No changes yet.</p>}
      {shown?.length > 0 && (
        <ul>
          {shown.map(event => (
            <li key={event.id}><span>{formatEventTime(event.ts, now)}</span> {describeEvent(event)}</li>
          ))}
        </ul>
      )}
    </section>
  )
}

/**
 * One radar at work, beside the map and list. row: as radarRow gives it.
 * open: chosen by the user, so with its details, and over the page where there is no room beside it.
 * Otherwise it is one picked to show the system working, and sits in the page there.
 * takeFocus: whether it was opened on this visit, rather than by the address.
 */
export default function RadarPanel({ row, open, receiver, radars, current, now, takeFocus, editing, onEditPin, onOpen, onOpenRadar, onClose }) {
  const { radar, label, name, from } = row
  const panel = useRef(null)
  const opener = useRef(null)
  useEffect(() => {
    if (!takeFocus || !open) return
    if (!panel.current.contains(document.activeElement)) opener.current = document.activeElement
    panel.current.scrollTop = 0
    panel.current.focus({ preventScroll: true })
  }, [radar.id, takeFocus, open])

  function close() {
    onClose()
    const back = opener.current
    if (back?.isConnected && back !== document.body) back.focus({ preventScroll: true })
    else panel.current?.focus({ preventScroll: true })
  }

  const place = radar.place ?? radar
  const period = radarPeriod(radar).seconds
  const doubted = pinDoubted(radar.pin)
  const byPulses = describePulsePlace(radar)
  const twin = byPulses?.alike && radars.find(other => other.id === byPulses.alike)
  const pulses = useEachMinute(open ? `/api/radar/tracks/${radar.id}/pulses` : null)
  // The estimate takes the commonest wait for every wait, which a radar with two of them does not have.
  const perSecond = pulseRate(pulses.data) ?? (radar.fingerprint?.spacing_ms ? Math.round(1000 / radar.fingerprint.spacing_ms) : null)
  return (
    <aside ref={panel} className={styles.panel} data-radar-panel data-open={open || undefined} data-editing={editing || undefined} tabIndex={-1} aria-label={`Radar ${label}`}
      onKeyDown={event => { if (open && event.key === 'Escape') close() }}>
      <header>
        <h3>Radar {label}{name && <span>{name}</span>}</h3>
        {open
          ? <button type="button" className={styles.close} onClick={close} aria-label="Close radar">×</button>
          : <button type="button" onClick={onOpen} aria-label={`Details of radar ${label}`}>Details</button>}
      </header>
      {radar.ghost_of ? <p>Copy of {radarLabel(radar.ghost_of)}</p> : !radar.confirmed && <p>{radar.held
        ? 'Possible: it may be a known radar nearby, placed wrongly. It counts once a search finds both.'
        : 'Possible: fewer than three fits so far.'}</p>}
      <LiveBeam key={`beam-${radar.iid}`} radar={radar} radars={radars} current={current} receiver={receiver} now={now} />
      {!open && <p className={styles.hint}>Select any radar on the map or in the list to see it here.</p>}
      {open && <><dl>
        <dt>Coordinates</dt>
        <dd>
          <a href={`https://www.google.com/maps?q=${place.lat},${place.lon}&t=k`} target="_blank" rel="noopener noreferrer">
            {place.lat.toFixed(4)}, {place.lon.toFixed(4)} ↗
          </a> {radar.pin ? 'your pin' : radar.pulse?.used ? `from ${byPulses.source}` : 'estimated'}
        </dd>
        {from && <><dt>From receiver</dt><dd>{from.short} ({Math.round(from.deg) % 360}°)</dd></>}
        <dt>Rotation</dt>
        <dd>{period.toFixed(4)} s ({(60 / period).toFixed(1)} rpm)</dd>
        <dt>Interrogations</dt>
        <dd>{perSecond ? `${perSecond} a second` : 'Not measured yet'}</dd>
        <dt>Pin</dt>
        <dd>
          <span style={{ color: TONES[!radar.pin ? 'none' : doubted ? 'warn' : 'good'] }}>{radar.pin ? `${formatKm(radar.pin.distance_km)} from the estimate` : 'None'}</span>
          {doubted && ' Check the pin: this may be another radar nearby.'}
          {' '}{onEditPin && <button type="button" onClick={onEditPin}>{radar.pin ? 'Edit pin' : 'Set pin'}</button>}
        </dd>
        {byPulses && <><dt>Pulse timing</dt>
          <dd>
            <a href={`https://www.google.com/maps?q=${radar.pulse.lat},${radar.pulse.lon}&t=k`} target="_blank" rel="noopener noreferrer"
              title={byPulses.title}>{byPulses.text} ↗</a>
            {byPulses.checkPin && <span style={{ color: TONES.warn }}> Check the pin: the pulses come from elsewhere.</span>}
            {twin && ` Its pulses alone could be those of radar ${radarLabel(twin)}, which turns alike.`}
          </dd></>}
        <dt>Uncertainty</dt>
        <dd>{radar.spread_km == null ? 'Not known yet' : `Half of recent estimates fall within ${formatKm(radar.spread_km)}`}</dd>
        <dt>Last located</dt>
        <dd>{formatAgo(radar.last_seen, now)}, {radar.fits} {radar.fits === 1 ? 'fit' : 'fits'} in all</dd>
        {radar.also_on.length > 0 && <><dt>Other codes</dt><dd>{radar.also_on.map(codeName).join(', ')}</dd></>}
      </dl>
      <PulsePattern key={`pulses-${radar.id}`} {...pulses} radars={radars} onOpen={onOpenRadar} />
      <History key={radar.id} radarId={radar.id} now={now} /></>}
    </aside>
  )
}
