import RadarPositionComparison from './RadarPositionComparison'
import {
  beamIsUncertain, describeBeam, describeOffset, describePeaks, describePinCheck, describeSpacing, historyScale, median, niceTicks, periodPpm, staggerPeaks,
} from '../utils/radarDetail'
import { fmtClock, fmtDateTime, formatAgo, formatKm } from '../utils/format'
import { describeSync, radarLabel } from '../utils/radarList'
import { useRadarDetail } from '../hooks/useRadarDetail'
import { useRadarTracks } from '../hooks/useRadarTracks'
import pageStyles from '../pages/RadarPage.module.css'
import styles from './RadarListPanel.module.css'
import { radarSignedOffsets } from '../utils/radarSignedOffsets'
import { confidenceRows } from '../utils/radarConfidence'
import { INSET, LINE, NEUTRAL } from '../utils/theme'

const INK = { muted: NEUTRAL, grid: LINE, axis: LINE, surface: INSET }
const FIT = '#bc8cff'

const CONFIDENCE_TONES = { good: '#3fb950', warn: '#d29922', none: NEUTRAL }

// Times and distances on these charts, which are too small for a full date.
const timeLabel = (ts, spanS) => spanS < 86400 ? fmtClock(ts) : fmtDateTime(ts).split(' ').slice(0, 2).join(' ')
// Every fit's offset from the pin along one axis over time. Hover a dot for its value.
function FitHistory({ title, points, format, references }) {
  const width = 360
  const height = 150
  const pad = { left: 44, right: 10, top: 10, bottom: 22 }
  const times = points.map(point => point.ts)
  const t0 = Math.min(...times)
  const t1 = Math.max(...times)
  // At least 30 m is shown, so that ticks are never finer than their labels.
  const { low, high } = historyScale([...points, ...references].map(item => item.value), { zero: true, minSpan: 0.03 })
  const ticks = niceTicks(low, high, 3)
  const yMin = ticks[0]
  const yMax = ticks[ticks.length - 1]
  const x = ts => pad.left + (ts - t0) / Math.max(t1 - t0, 1) * (width - pad.left - pad.right)
  const y = value => height - pad.bottom - (value - yMin) / (yMax - yMin) * (height - pad.top - pad.bottom)
  return (
    <figure className={styles.figure}>
      <figcaption>{title}</figcaption>
      <svg viewBox={`0 0 ${width} ${height}`} width="100%" style={{ maxWidth: width }} role="img" aria-label={title}>
        {ticks.map(value => (
          <g key={value}>
            <line x1={pad.left} x2={width - pad.right} y1={y(value)} y2={y(value)} stroke={value === 0 ? INK.axis : INK.grid} />
            <text x={pad.left - 4} y={y(value) + 3} fill={INK.muted} fontSize="10" textAnchor="end">{format(value)}</text>
          </g>
        ))}
        <text x={pad.left} y={height - 6} fill={INK.muted} fontSize="10">{timeLabel(t0, t1 - t0)}</text>
        <text x={width - pad.right} y={height - 6} fill={INK.muted} fontSize="10" textAnchor="end">{timeLabel(t1, t1 - t0)}</text>
        {references.map(({ label, value, colour, dash }) => (
          <line key={label} x1={pad.left} x2={width - pad.right} y1={y(value)} y2={y(value)} stroke={colour} strokeDasharray={dash}>
            <title>{`${label}: ${format(value)}`}</title>
          </line>
        ))}
        {points.map((point, index) => (
          <g key={`${point.ts}:${index}`}>
            <circle cx={x(point.ts)} cy={y(point.value)} r={4} fill={FIT} stroke={INK.surface} strokeWidth={2} />
            <circle cx={x(point.ts)} cy={y(point.value)} r={9} fill="transparent">
              <title>{`${fmtDateTime(point.ts)}\n${format(point.value)}`}</title>
            </circle>
          </g>
        ))}
      </svg>
      {references.length > 0 && <div className={styles.legend}>{references.map(({ label, value, colour, dash }) => (
        <span key={label}>
          <svg width="14" height="8" aria-hidden="true"><line x1="0" x2="14" y1="4" y2="4" stroke={colour} strokeDasharray={dash} /></svg>
          {' '}{label}: {format(value)}
        </span>
      ))}</div>}
    </figure>
  )
}

export function SignedFitHistory({ detail }) {
  const series = radarSignedOffsets(detail)
  if (!series) return null
  const format = value => {
    const rounded = Math.round(value * 1000)
    return `${rounded > 0 ? '+' : ''}${rounded} m`
  }
  return (
    <details>
      <summary>Fits east and north of the pin</summary>
      <div className={styles.detailCharts}>
        {series.map(({ axis, points, references }) => (
          <div key={axis}>
            {points.length > 0
              ? <FitHistory title={axis === 'east' ? 'East (+) or west (−) of the pin' : 'North (+) or south (−) of the pin'} points={points} references={references} format={format} />
              : <p className={styles.detailMuted}>No data.</p>}
          </div>
        ))}
      </div>
    </details>
  )
}

function Fingerprint({ fp, now }) {
  if (!fp) {
    return (
      <>
        <dt>Interrogations</dt>
        <dd className={styles.detailMuted}>Not measured yet</dd>
      </>
    )
  }
  const stagger = staggerPeaks(fp)
  return (
    <>
      <dt>Interrogations</dt>
      <dd>
        {describeSpacing(fp)}
        {fp.above_chance != null && <span className={styles.detailMuted}> · fits {Math.round(fp.above_chance * 100)}% of gaps above chance</span>}
        {fp.steady === false && <span style={{ color: '#d29922' }}> · was {fp.previous_spacing_ms.toFixed(2)} ms last search</span>}
      </dd>
      <dt title="The most common gaps between replies and their share; whole multiples of the spacing are missed replies">Common gaps</dt>
      <dd>
        {describePeaks(fp) ?? '—'}
        {stagger.length > 0 && <span style={{ color: '#d29922' }}> · not all multiples of the spacing: it may stagger, or another radar is mixed in</span>}
      </dd>
      <dt title="Median replies per burst. The beam span is the turn covered by a long burst (90th percentile of bursts with three or more replies): replies from beyond the antenna's half-power width widen it, and a second radar mixed in can inflate it">Bursts</dt>
      <dd>
        median {fp.replies_per_burst} replies · {describeBeam(fp) ?? 'too few long bursts to measure the beam'}
        {beamIsUncertain(fp) && <span style={{ color: '#d29922' }}> · few bursts, uncertain</span>}
        <span className={styles.detailMuted}> · {fp.bursts} bursts, {fp.gaps} gaps · {formatAgo(fp.ts, now)}</span>
      </dd>
    </>
  )
}

/** The figures behind one radar's place and timing, for debug mode. RadarPanel is what everyone sees. */
export default function RadarDiagnostics({ radarId }) {
  const { radars } = useRadarTracks()
  const { detail: read, failed, loadedAt } = useRadarDetail(radarId, radars)
  // The detail is read a little after the list; its sync comes from the list, so that both show one state.
  const listed = radars?.find(radar => radar.id === radarId)
  const detail = read && listed ? { ...read, sync: listed.sync } : read
  if (failed && !detail) {
    return <div className={styles.error} role="status">Could not load this radar. Retrying.</div>
  }
  if (!detail) return <div className={pageStyles.empty}>Loading…</div>
  const now = Date.now() / 1000
  const recent = detail.recent
  const ppm = periodPpm(recent)
  const ppmSpread = median(ppm.map(point => Math.abs(point.value)))
  const pinCheck = detail.pin && describePinCheck(detail.pin)
  const sync = describeSync(detail)
  return (
    <section className={styles.detail} aria-label={`Radar ${radarLabel(detail)}`}>
      <div className={styles.detailHeader}>
        <div>
          <strong>Radar {radarLabel(detail)}</strong>
          <span className={styles.detailMuted}> · IID {detail.iid} · Track {radarId}</span>
          {detail.pin?.note && <span> · {detail.pin.note}</span>}
          <span className={styles.detailMuted}>
            {' '}· {detail.ghost_of ? `copy of ${radarLabel(detail.ghost_of)}` : detail.confirmed ? 'located' : 'possible'}
          </span>
        </div>
      </div>
      {failed && (
        <div className={styles.error} role="status">
          Not updated since {fmtClock(loadedAt / 1000)}. Retrying.
        </div>
      )}
      <ul className={styles.confidence} aria-label="Confidence">
        {confidenceRows(detail, now).map(item => (
          <li key={item.label}>
            <span className={styles.confidenceLabel}>{item.label}</span>
            <span style={{ color: CONFIDENCE_TONES[item.tone] }}>{item.state}</span>
            <span className={styles.confidenceEvidence}>{item.evidence}</span>
          </li>
        ))}
      </ul>
      <dl className={styles.facts}>
        <dt>Location</dt>
        <dd>
          <a
            className={styles.place}
            href={`https://www.google.com/maps?q=${detail.lat},${detail.lon}&t=k`}
            target="_blank"
            rel="noopener noreferrer"
            title="Open in Google Maps satellite view"
          >
            {detail.lat.toFixed(4)}, {detail.lon.toFixed(4)} ↗
          </a>
        </dd>
        <dt>Sync</dt>
        <dd>
          <span style={{ color: { good: '#3fb950', warn: '#d29922', none: NEUTRAL }[sync.tone] }}>{sync.text}</span>
          {sync.title && <span className={styles.detailMuted}> · {sync.title}</span>}
        </dd>
        <dt>Pin</dt>
        <dd>
          {detail.pin
            ? <span style={{ color: pinCheck.tone === 'good' ? '#3fb950' : '#d29922' }}>{describeOffset(detail.place_offset, 'pin')}{pinCheck.text}</span>
            : 'None'}
        </dd>
        <dt>Uncertainty</dt>
        <dd>{formatKm(detail.spread_km)}</dd>
        <dt>Rotation</dt>
        <dd>
          {detail.period_s.toFixed(4)} s from its fits ({(60 / detail.period_s).toFixed(1)} rpm)
          {ppmSpread != null && recent.length > 2 && <span className={styles.detailMuted}> · fits vary by a median {Math.round(ppmSpread)} ppm</span>}
        </dd>
        <dt>Fits</dt>
        <dd>
          {detail.fits}, last {formatAgo(detail.last_seen, now)}
        </dd>
        <Fingerprint fp={detail.fingerprint} now={now} />
      </dl>
      <RadarPositionComparison radarId={radarId} detail={detail} />
      <SignedFitHistory detail={detail} />
    </section>
  )
}
