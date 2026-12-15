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
        <StatCard label="Live Aircraft"    value={snapshot.aircraft_count}          accent="blue"   />
        <StatCard label="Live Military"    value={snapshot.live_military ?? 0}      accent="purple" />
        <StatCard label="Msgs / sec"   value={snapshot.msg_per_sec}             accent="green"  />
        {mlatEnabled && (
          <StatCard label="MLAT now"  value={snapshot.mlat_aircraft_count ?? 0} accent="blue" />
        )}
        {mlatEnabled && (
          <StatCard label="MLAT / sec"     value={snapshot.mlat_per_sec ?? 0}       accent="green" />
        )}
        <StatCard label="Aircraft Today"   value={snapshot.unique_today ?? '—'}     accent="blue"   />
        <StatCard label="Military Today"   value={snapshot.unique_today_military ?? '—'} accent="purple" />
        <StatCard label="Msgs since start"   value={new Intl.NumberFormat(undefined, { notation: 'compact', maximumFractionDigits: 2 }).format(snapshot.total_messages ?? 0)} accent="green"  />
      </div>
      <div className={styles.metrics}>
        {changes.aircraft != null && changes.messages != null && (
          <span title="Last five completed minutes compared with the preceding five">
            5 min avg vs prior 5 min <b>{signed(changes.aircraft)}</b> aircraft · <b>{signed(changes.messages)}</b> msg/s
          </span>
        )}
        {Number.isFinite(fresh) && r.tracked != null && (
          <span>Fresh positions {r.pos_fresh_s != null && `(≤${r.pos_fresh_s}s)`} <b>{fresh}/{r.tracked}</b>
            {r.tracked > 0 && ` · ${Math.round(fresh / r.tracked * 100)}%`}
          </span>
        )}
        {r.range_p95_nm != null && (
          <span title="95th percentile of fresh ADS-B distances">ADS-B range P95 <b>{r.range_p95_nm.toFixed(1)} nm</b></span>
        )}
        {r.local_input != null && r.window_s > 0 && (
          <span>Local input ({r.window_s}s) <b>{(r.local_input / r.window_s).toFixed(1)} msg/s</b></span>
        )}
      </div>
    </>
  )
}

function StatCard({ label, value, accent }) {
  return (
    <div className={`${styles.card} ${styles[accent]}`}>
      <div className={styles.value}>{value}</div>
      <div className={styles.label}>{label}</div>
    </div>
  )
}
