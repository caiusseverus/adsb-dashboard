import { useState, useEffect } from 'react'
import styles from './StatusPage.module.css'
import { fmtBytes } from '../utils/format'
import { growthText, healthChecks, verdict } from '../utils/systemHealth'
import { useResource } from '../utils/useResource'
import DataTable from '../components/DataTable'
import { RequestState } from '../components/RequestState'

const API_BASE = import.meta.env.PROD ? '' : 'http://localhost:8000'

const STATE_WORDS = { ok: 'OK', warn: 'Warning', bad: 'Fault', off: 'Off', wait: 'Waiting' }

function storedKinds(cfg) {
  return [
    ['aircraft', 'Aircraft', 'For ever'],
    ['visits', 'Visits', 'For ever'],
    ['receiver', 'Receiver history', `Daily totals for ever; charts ${cfg.receiver_minutes_retention_days} days; aircraft types and operators by the minute ${cfg.minute_stats_retention_days} days`],
    ['coverage', 'Coverage', `Daily totals for ever; positions ${cfg.coverage_retention_days} days`],
    ['events', 'Events', `${cfg.event_retention_days} days`],
    ['radar', 'Radar', `Radars for ever; full details of each fit ${cfg.radar_fit_retention_days} days`],
    ['other', 'Other', ''],
  ]
}

export default function StatusPage() {
  const [preparing, setPreparing] = useState(false)
  const [measure, setMeasure] = useState(false)
  const server   = useResource(`${API_BASE}/api/settings`)
  const settings = useResource(`${API_BASE}/api/status`, { pollMs: preparing ? 5000 : 0 })
  const health   = useResource(`${API_BASE}/api/status/health`, { pollMs: 5000, timeoutMs: 15_000 })
  const backup   = useResource(`${API_BASE}/api/status/backup`, { pollMs: 60_000 })
  const database = useResource(`${API_BASE}/api/status/database`, { pollMs: 600_000 })
  // Measuring reads the whole database, so it waits to be asked for.
  const sizes    = useResource(measure ? `${API_BASE}/api/status/storage` : null, { timeoutMs: 300_000 })
  const status = settings.data
  // Follow the first terrain download until it ends.
  useEffect(() => setPreparing(!!status?.terrain_progress), [status])

  const cfg    = status?.config
  const kinds  = sizes.data?.kinds
  const checks = health.data && healthChecks(health.data, {
    backups: backup.data, backupError: backup.error, slowDecoder: cfg?.native_decoder === false,
  })
  const says = health.error ? { state: 'wait', text: 'State not known' } : checks && verdict(checks)

  return (
    <main className={styles.main}>
      <h1 className={styles.title}>Status</h1>

      <section className={styles.card} aria-label="Is it working">
        <RequestState resource={health} name="the state of the dashboard" />
        {says && <h2 className={styles.verdict} data-state={says.state} role="status">{says.text}</h2>}
        {checks && !health.error && (
          <dl className={styles.checks}>
            {checks.map(({ name, state, text }) => (
              <div key={name} className={styles.check} data-state={state}>
                <dt>{name}</dt>
                <dd className={styles.checkState}>{STATE_WORDS[state]}</dd>
                <dd className={styles.checkText}>{text}</dd>
              </div>
            ))}
          </dl>
        )}
        {cfg?.native_decoder === false && cfg.native_decoder_error && (
          <p className={styles.tableNote}>Decoder: {cfg.native_decoder_error}</p>
        )}
      </section>

      {status?.terrain_progress && (
        <p className={styles.progressNote}>
          Preparing terrain: map tile {status.terrain_progress.tile} of {status.terrain_progress.total}.
          Each missing tile is downloaded once, 0.7 MB or more. The rest of the dashboard works meanwhile.
        </p>
      )}

      <section className={styles.card}>
        <h2 className={styles.cardTitle}>Storage</h2>
        <RequestState resource={database} name="the size of the database" />
        {database.data && (
          <p className={styles.storageLine}>
            <strong>{fmtBytes(database.data.size_bytes)}</strong> database{database.data.free_bytes >= 1024 ** 2 && `, ${fmtBytes(database.data.free_bytes)} of it free for new data`}. {database.data.aircraft.toLocaleString('en-GB')} aircraft recorded. {growthText(database.data.growth)}
          </p>
        )}
        {cfg && (
          <DataTable label="Stored data" rowKey={([kind]) => kind}
            rows={storedKinds(cfg).filter(([kind]) => kind !== 'other' || kinds)}
            columns={[
              { key: 'data', label: 'Data', cell: ([, label]) => label },
              { key: 'kept', label: 'Kept', cell: ([, , kept]) => kept },
              ...(kinds ? [{ key: 'size', label: 'Size', num: true, value: ([kind]) => kinds[kind], cell: ([kind]) => fmtBytes(kinds[kind]) }] : []),
            ]} />
        )}
        {!measure && <button type="button" className={styles.measure} onClick={() => setMeasure(true)}>Show the size of each</button>}
        {measure && <RequestState resource={sizes} name="the sizes, which can take a minute" />}
        {sizes.data && !kinds && <p className={styles.tableNote}>This server cannot measure them.</p>}
      </section>

      <section className={styles.card}>
        <h2 className={styles.cardTitle}>Settings in use</h2>
        <RequestState resource={settings} name="the settings" />
        {cfg && <div className={styles.configGrid}>
          <ConfigRow label="Messages needed before an aircraft is recorded" value={cfg.ghost_filter_msgs > 0 ? cfg.ghost_filter_msgs : 'Off'} />
          <ConfigRow label="A type is rare below" value={`${cfg.rare_threshold} aircraft`} />
          <ConfigRow label="Version" value={cfg.built ? `${cfg.version}, built ${cfg.built.slice(0, 10)}` : cfg.version} />
        </div>}
        <IgnoredSettings ignored={server.data?.ignored} />
      </section>

      <section className={styles.card}>
        <h2 className={styles.cardTitle}>Data sources</h2>
        <div className={styles.ackGrid}>
          <AckItem name="ADS-B Exchange" url="https://www.adsbexchange.com" desc="Registration, operator, type and military flag" />
          <AckItem name="hexdb.io" url="https://hexdb.io" desc="Registration and type" />
          <AckItem name="tar1090" url="https://github.com/wiedehopf/tar1090" desc="Registration and type (tar1090-db)" />
          <AckItem name="Planespotters.net" url="https://www.planespotters.net" desc="Aircraft photos" />
        </div>
      </section>
    </main>
  )
}

const IGNORED = [
  ['moved', 'Now in Settings'],
  ['unused', 'No longer used'],
  ['invalid', 'Not valid'],
  ['unknown', 'Not recognised'],
]

function IgnoredSettings({ ignored }) {
  const lists = IGNORED.filter(([key]) => ignored?.[key]?.length)
  if (!lists.length) return null
  return (
    <details>
      <summary>Lines in the server’s environment that have no effect</summary>
      {lists.map(([key, title]) => <p key={key} className={styles.tableNote}><strong>{title}:</strong> {ignored[key].join(', ')}</p>)}
    </details>
  )
}

function AckItem({ name, url, desc }) {
  return (
    <div className={styles.ackItem}>
      <a href={url} target="_blank" rel="noopener noreferrer" className={styles.ackLink}>{name}</a>
      <span className={styles.ackDesc}>{desc}</span>
    </div>
  )
}

function ConfigRow({ label, value }) {
  return (
    <div className={styles.configRow}>
      <span className={styles.configLabel}>{label}</span>
      <span className={styles.configValue}>{value}</span>
    </div>
  )
}
