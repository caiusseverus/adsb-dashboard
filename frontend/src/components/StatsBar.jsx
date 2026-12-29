import { fiveMinuteChanges, signed } from '../utils/liveAnalytics'
import styles from './StatsBar.module.css'

export default function StatsBar({ snapshot }) {
  const mlatEnabled = (snapshot.mlat_total ?? 0) > 0
  const changes = fiveMinuteChanges(snapshot.rate_history)
  const r = snapshot.receiver ?? {}
  const fresh = r.fresh_adsb + r.fresh_mlat
  return (
    <>
      <div className={mlatEnabled ? styles.bar : styles.bar + ' ' + styles.six}>
        <StatCard label="Aircraft now"    value={snapshot.aircraft_count} accent="blue" />
        <StatCard label="Military now"    value={snapshot.live_military ?? 0} accent="purple" />
        <StatCard label="Messages/s"   value={snapshot.msg_per_sec} accent="green" />
        {mlatEnabled && (
          <StatCard label="MLAT now"  value={snapshot.mlat_aircraft_count ?? 0} accent="blue" />
        )}
        {mlatEnabled && (
          <StatCard label="MLAT/s"     value={snapshot.mlat_per_sec ?? 0} accent="green" />
        )}
        <StatCard label="Aircraft today"   value={snapshot.unique_today ?? '—'} accent="blue" />
        <StatCard label="Military today"   value={snapshot.unique_today_military ?? '—'} accent="purple" />
        <StatCard label="Messages since restart"   value={new Intl.NumberFormat(undefined, { notation: 'compact', maximumFractionDigits: 2 }).format(snapshot.total_messages ?? 0)} accent="green" />
      </div>
      <div className={styles.metrics}>
        {changes.aircraft != null && changes.messages != null && (
          <span>
            Last 5 min: <b>{signed(changes.aircraft)}</b> aircraft · <b>{signed(changes.messages)}</b> msg/s
          </span>
        )}
        {Number.isFinite(fresh) && r.tracked != null && (
          <span>With current position <b>{fresh} of {r.tracked}</b>
            {r.tracked > 0 && ` (${Math.round(fresh / r.tracked * 100)}%)`}
          </span>
        )}
        {r.range_p95_nm != null && (
          <span title="95% of ADS-B positions are within this range">ADS-B range (95%) <b>{r.range_p95_nm.toFixed(1)} nm</b></span>
        )}
      </div>
    </>
  )
}

/** `accent` is the colour of the card's top edge, in the Classic look only. */
function StatCard({ label, value, accent }) {
  return (
    <div className={styles.card} data-accent={accent}>
      <div className={styles.value}>{typeof value === 'number' ? value.toLocaleString() : value}</div>
      <div className={styles.label}>{label}</div>
    </div>
  )
}
