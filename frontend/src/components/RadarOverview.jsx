import { useRadarCodes } from '../hooks/useRadarCodes'
import { useRadarTracks } from '../hooks/useRadarTracks'
import { openRadar } from '../utils/address'
import { formatKm } from '../utils/format'
import { describeActivity, radarOverview } from '../utils/radarOverview'
import { SYNC_STATES } from '../utils/radarTiming'
import { useResource } from '../utils/useResource'
import pageStyles from '../pages/RadarPage.module.css'
import { TONES } from './RadarTable'
import styles from './RadarOverview.module.css'

const API_BASE = import.meta.env.PROD ? '' : 'http://localhost:8000'
const ACCURACY_POLL_MS = 600_000

const TERMS = [
  ['Code (II or SI)', 'The number a radar puts in its interrogations and aircraft send back. Several radars can share one.'],
  ['Sync', 'Whether the dashboard knows where the beam points now. Locked: confirmed by recent replies. Holding: no recent replies, carrying on. Acquiring: not yet reliable. Searching: not known yet. Fewer radars lock when traffic is light, such as at night.'],
  ['Fit', "One estimate of a radar's location."],
  ['Uncertainty', "Half of recent estimates fall within this distance."],
  ['Pin', 'A location you set by hand. It is used instead of the estimate.'],
  ['Possible', 'Fewer than three fits so far.'],
]

// Holding and acquiring share amber, as everywhere on the page; the lighter one is holding.
const STATE_OPACITY = { holding: 0.55 }

const percent = share => `${Math.round(100 * share)}%`

function Figure({ label, value, children }) {
  return (
    <div className={styles.figure}>
      <dt>{label}</dt>
      <dd><strong>{value}</strong>{children && <span>{children}</span>}</dd>
    </div>
  )
}

function SyncBar({ states, total }) {
  const shown = Object.entries(states).map(([key, count]) => ({
    key, count, label: SYNC_STATES[key].label, style: { background: TONES[SYNC_STATES[key].tone], opacity: STATE_OPACITY[key] },
  }))
  return (
    <section aria-label="Sync of the located radars">
      <h3>Sync now</h3>
      <div className={styles.bar} aria-hidden="true">
        {shown.filter(state => state.count > 0).map(({ key, count, label, style }) => (
          <i key={key} style={{ ...style, flexGrow: count }} title={`${label}: ${count} of ${total}`} />
        ))}
      </div>
      <ul className={styles.key}>
        {shown.map(({ key, count, label, style }) => <li key={key}><i style={style} aria-hidden="true" />{label} <b>{count}</b></li>)}
      </ul>
    </section>
  )
}

function PinDistances({ pins }) {
  const most = Math.max(...pins.bins.map(bin => bin.count))
  return (
    <section aria-label="Distance from estimate to pin">
      <h3>Distance from estimate to pin</h3>
      <ul className={styles.bins}>
        {pins.bins.map(({ label, count }) => (
          <li key={label} title={`${count} of ${pins.count} pinned radars`}>
            <span>{label}</span>
            <span className={styles.track}><i style={{ width: `${100 * count / most}%` }} /></span>
            <b>{count}</b>
          </li>
        ))}
      </ul>
    </section>
  )
}

/** What the system is doing and how well: the radars found and followed, and how far off places are. */
export default function RadarOverview({ heard, locating }) {
  const { radars, failed } = useRadarTracks()
  const { codes } = useRadarCodes()
  const { data: accuracy } = useResource(locating ? `${API_BASE}/api/localise/accuracy?hours=24` : null, { pollMs: ACCURACY_POLL_MS })
  const now = Date.now() / 1000
  const overview = radarOverview(radars, now)
  const aircraft = accuracy?.all
  const pins = overview?.pins
  return (
    <section className={pageStyles.card} data-panel="overview" aria-labelledby="radar-overview-title">
      <h2 id="radar-overview-title" className={pageStyles.cardTitle}>System overview</h2>
      {!overview ? <p className={pageStyles.cardSub}>{failed ? 'Could not load the radars. Retrying.' : 'Loading…'}</p> : <>
        <p className={styles.doing}>{describeActivity(overview, codes && codes.filter(code => heard(code, now)).length, locating)}</p>
        <dl className={styles.figures}>
          <Figure label="Radars located" value={overview.located}>
            {[overview.possible > 0 && `${overview.possible} more possible`, overview.newThisWeek > 0 && `${overview.newThisWeek} new this week`].filter(Boolean).join(', ')}
          </Figure>
          <Figure label="Located in 24 h" value={overview.lastDay}>{overview.lastHour} in the last hour</Figure>
          {pins.count > 0 && (
            <Figure label="Radar position error" value={formatKm(pins.median_km)}>
              median against {pins.count} pin{pins.count === 1 ? '' : 's'}, 90% within {formatKm(pins.p90_km)}
            </Figure>
          )}
          {aircraft?.placed > 0 && (
            <Figure label="Aircraft position error" value={formatKm(aircraft.median_km)}>
              median against ADS-B in 24 h, {percent(aircraft.placed / aircraft.tried)} located
            </Figure>
          )}
        </dl>
        {overview.located > 0 && (
          <div className={styles.charts}>
            <SyncBar states={overview.states} total={overview.located} />
            {pins.count > 0 && <PinDistances pins={pins} />}
          </div>
        )}
        {pins.doubtful.length > 0 && (
          <p className={styles.doubtful}>
            Check {pins.doubtful.length === 1 ? 'this pin' : 'these pins'}, far from the estimate:
            {pins.doubtful.map(radar => (
              <button key={radar.id} type="button" title={radar.note ?? undefined} onClick={() => openRadar(radar.id, true)}>
                {radar.label} · {formatKm(radar.km)}
              </button>
            ))}
          </p>
        )}
      </>}
      <details className={styles.terms}>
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
