import { useState, useEffect } from 'react'
import styles from './StatusPage.module.css'
import { fmtBytes } from '../utils/format'
import { useResource } from '../utils/useResource'
import { RequestState } from '../components/RequestState'

const API_BASE = import.meta.env.PROD ? '' : 'http://localhost:8000'

const TABLE_DESCRIPTIONS = {
  minute_stats:           { label: 'Minute stats',          desc: 'Per-minute aggregate receiver metrics (msg rate, aircraft count, signal)' },
  minute_df_counts:       { label: 'DF counts / minute',    desc: 'Per-minute breakdown of Mode-S downlink format message counts' },
  minute_type_counts:     { label: 'Type counts / minute',  desc: 'Per-minute aircraft count by ICAO type code' },
  minute_operator_counts: { label: 'Operator counts / min', desc: 'Per-minute aircraft count by operator' },
  daily_aircraft_seen:    { label: 'Daily aircraft seen',   desc: 'One row per aircraft per day; used to compute unique daily counts' },
  day_stats:              { label: 'Day stats',             desc: 'Daily rollup of aggregate metrics; kept permanently' },
  aircraft_registry:      { label: 'Aircraft registry',     desc: 'All aircraft ever seen; enrichment data, flags; kept permanently' },
  coverage_samples:       { label: 'Coverage samples',      desc: 'Per-minute range/bearing/altitude samples; used for polar plot and range charts' },
  acas_events:            { label: 'ACAS events',           desc: 'Decoded TCAS/ACAS Resolution Advisory events' },
  squawk_events:          { label: 'Emergency squawks',     desc: 'Emergency squawk observations (7700/7600/7500); 90-day retention' },
}

function fmtRows(n) {
  return n?.toLocaleString() ?? '—'
}

const DATE_FMT = { day: 'numeric', month: 'short', year: 'numeric' }

function fmtTs(ts) {
  if (!ts) return '—'
  // date strings arrive as "YYYY-MM-DD"; append time so Date parses in local tz
  const d = typeof ts === 'string'
    ? new Date(ts + 'T00:00:00')
    : new Date(ts * 1000)
  return d.toLocaleDateString('en-GB', DATE_FMT)  // e.g. "5 Mar 2026"
}

function RetentionBadge({ expires, retainDays }) {
  if (!expires) {
    return <span className={styles.permanent}>Permanent</span>
  }
  return <span className={styles.expiring}>{retainDays}d retention</span>
}

export default function StatusPage() {
  // The settings answer at once; the table counts take longer and fill in behind them.
  const [preparing, setPreparing] = useState(false)
  const settings = useResource(`${API_BASE}/api/status`, { pollMs: preparing ? 5000 : 0 })
  const storage  = useResource(`${API_BASE}/api/status/tables`)
  const status = settings.data
  // Follow the first terrain download until it ends.
  useEffect(() => setPreparing(!!status?.terrain_progress), [status])

  const cfg    = status?.config
  const tables = storage.data?.tables ?? []
  const rowsOf = name => storage.loading ? '…' : fmtRows(tables.find(t => t.table === name)?.rows)

  return (
    <main className={styles.main}>
      {/* Summary header */}
      <div className={styles.summaryRow}>
        <div className={styles.summaryCard}>
          <div className={styles.summaryLabel}>Database size</div>
          <div className={styles.summaryValue}>{storage.loading ? '…' : fmtBytes(storage.data?.db_size_bytes)}</div>
        </div>
        <div className={styles.summaryCard}>
          <div className={styles.summaryLabel}>Total aircraft</div>
          <div className={styles.summaryValue}>
            {rowsOf('aircraft_registry')}
          </div>
        </div>
        <div className={styles.summaryCard}>
          <div className={styles.summaryLabel}>ACAS events</div>
          <div className={styles.summaryValue}>
            {rowsOf('acas_events')}
          </div>
        </div>
        <div className={styles.summaryCard}>
          <div className={styles.summaryLabel}>Coverage samples</div>
          <div className={styles.summaryValue}>
            {rowsOf('coverage_samples')}
          </div>
        </div>
      </div>

      {cfg?.native_decoder === false && (
        <div className={styles.debugError} role="alert">
          The fast message decoder is not available, so messages are decoded by the slower Python one.
          Build it with <code>make -C backend/native</code> and restart.
          {cfg.native_decoder_error && ` Reason: ${cfg.native_decoder_error}`}
        </div>
      )}

      {status?.terrain_progress && (
        <p className={styles.progressNote}>
          Preparing terrain: map tile {status.terrain_progress.tile} of {status.terrain_progress.total}.
          Each missing tile is downloaded once, 0.7 MB or more. The rest of the dashboard works meanwhile.
        </p>
      )}

      {/* Table breakdown */}
      <div className={styles.card}>
        <div className={styles.cardHeader}>
          <span className={styles.cardTitle}>Storage breakdown by table</span>
        </div>
        <RequestState resource={storage} name="the table sizes" />
        {storage.data && (
          <>
            <div className={styles.scroll}><table className={styles.table}>
              <thead>
                <tr>
                  <th>Table</th>
                  <th>Description</th>
                  <th className={styles.num}>Rows</th>
                  <th className={styles.num}>Size</th>
                  <th>Oldest record</th>
                  <th>Newest record</th>
                  <th>Retention</th>
                </tr>
              </thead>
              <tbody>
                {tables.map(t => {
                  const meta = TABLE_DESCRIPTIONS[t.table] ?? { label: t.table, desc: '' }
                  return (
                    <tr key={t.table}>
                      <td className={styles.tableName}>{meta.label}</td>
                      <td className={styles.desc}>{meta.desc}</td>
                      <td className={styles.num}>{fmtRows(t.rows)}</td>
                      <td className={styles.num}>{fmtBytes(t.size_bytes)}</td>
                      <td className={styles.muted}>{fmtTs(t.oldest)}</td>
                      <td className={styles.muted}>{fmtTs(t.newest)}</td>
                      <td><RetentionBadge expires={t.expires} retainDays={t.retain_days} /></td>
                    </tr>
                  )
                })}
              </tbody>
            </table></div>
            <div className={styles.tableNote}>
              Table sizes include associated indexes. Remaining difference from total is SQLite free-page pool (space reclaimed from deleted rows, reused on next write).
            </div>
          </>
        )}
      </div>

      {/* Acknowledgements */}
      <div className={styles.card}>
        <div className={styles.cardHeader}>
          <span className={styles.cardTitle}>Data sources &amp; acknowledgements</span>
        </div>
        <div className={styles.ackGrid}>
          <AckItem
            name="ADS-B Exchange"
            url="https://www.adsbexchange.com"
            desc="Aircraft enrichment data (registration, operator, type, military flag)"
          />
          <AckItem
            name="hexdb.io"
            url="https://hexdb.io"
            desc="Aircraft registration and type lookup by ICAO hex address"
          />
          <AckItem
            name="tar1090"
            url="https://github.com/wiedehopf/tar1090"
            desc="Aircraft database (tar1090-db) used for local registration lookup"
          />
          <AckItem
            name="Planespotters.net"
            url="https://www.planespotters.net"
            desc="Aircraft photos displayed in the aircraft detail panel"
          />
        </div>
      </div>

      {/* Config */}
      <div className={styles.card}>
        <div className={styles.cardHeader}>
          <span className={styles.cardTitle}>Active configuration</span>
        </div>
        <RequestState resource={settings} name="the configuration" />
        {cfg && <div className={styles.configGrid}>
          <ConfigRow label="Minute stats retention"  value={`${cfg.minute_stats_retention_days} days`} />
          <ConfigRow label="Coverage retention"      value={`${cfg.coverage_retention_days} days`} />
          <ConfigRow label="ACAS events retention"   value={`${cfg.acas_retention_days} days`} />
          <ConfigRow label="Ghost filter threshold"  value={cfg.ghost_filter_msgs > 0 ? `${cfg.ghost_filter_msgs} messages` : 'Disabled'} />
          <ConfigRow label="Rare type threshold"     value={`≤ ${cfg.rare_threshold} aircraft of type`} />
        </div>}
      </div>
    </main>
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
