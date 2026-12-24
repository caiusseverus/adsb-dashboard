import RadarPositionComparison from './RadarPositionComparison'
import { useState } from 'react'
import {
  beamIsUncertain, describeBeam, describeEvidence, describeOffset, describePeaks, describePinCheck, describeSpacing, historyBreaks, historyScale, median, niceTicks, periodPpm, scatterExtentKm, staggerPeaks,
} from '../utils/radarDetail'
import { KM_PER_NM, fmtClock, fmtDateTime, formatAgo, formatKm } from '../utils/format'
import { describeSync, radarLabel } from '../utils/radarList'
import { radarSpread, shiftEllipse } from '../utils/radarEllipses'
import { useRadarDetail } from '../hooks/useRadarDetail'
import { useRadarTracks } from '../hooks/useRadarTracks'
import pageStyles from '../pages/RadarPage.module.css'
import styles from './RadarListPanel.module.css'
import { rollingPlacePoints, rollingPlaceBreaks, rollingPlaceTrail } from '../utils/radarRollingPlace'
import { radarSignedOffsets } from '../utils/radarSignedOffsets'
import { confidenceRows } from '../utils/radarConfidence'

const AGREE_KM = 5
const INK = { text: '#c9d1d9', muted: '#8b949e', grid: '#21262d', axis: '#30363d', surface: '#0d131a' }
const FIT = '#bc8cff'
const PLACE = '#f0883e'

const CONFIDENCE_TONES = { good: '#3fb950', warn: '#d29922', none: '#8b949e' }

// Times and distances on these charts, which are too small for a full date.
const timeLabel = (ts, spanS) => spanS < 86400 ? fmtClock(ts) : fmtDateTime(ts).split(' ').slice(0, 2).join(' ')
// Everything in one chart is in one unit: metres when it all lies within 1 km, else nautical miles.
const chartUnit = km => km < 1 ? { km: 0.001, name: 'm' } : { km: KM_PER_NM, name: 'nm' }

// Fits around the pin (or the estimated location). North is up.
function FitScatter({ detail, ellipse }) {
  const size = 260
  const pad = 28
  const [showTrail, setShowTrail] = useState(false)
  const trail = rollingPlaceTrail(detail)
  const shown = showTrail ? trail : []
  const breaks = rollingPlaceBreaks(shown)
  const baselineHalf = scatterExtentKm(detail, AGREE_KM, ellipse)
  const half = Math.max(baselineHalf, ...shown.map(point =>
    1.15 * Math.max(Math.abs(point.east_km), Math.abs(point.north_km))))
  const scale = (size - 2 * pad) / (2 * half)
  const x = east => size / 2 + east * scale
  const y = north => size / 2 - north * scale
  const unit = chartUnit(half)
  const ticks = niceTicks(-half / unit.km, half / unit.km, 4).map(value => value * unit.km).filter(value => Math.abs(value) <= half)
  const reference = detail.relative_to === 'pin' ? 'Pin' : 'Estimated location'
  return (
    <figure className={styles.figure}>
      <figcaption>Recent fits, {unit.name} from the {reference.toLowerCase()}</figcaption>
      {trail.length > 0 && <label>
        <input type="checkbox" checked={showTrail} onChange={event => setShowTrail(event.target.checked)} />
        {' '}Show how the estimate moved
      </label>}
      <svg viewBox={`0 0 ${size} ${size}`} width={size} height={size} role="img" aria-label={`${detail.recent.length} recent fits around the ${reference.toLowerCase()}`}>
        {ticks.map(value => (
          <g key={value}>
            <line x1={x(value)} x2={x(value)} y1={pad} y2={size - pad} stroke={value === 0 ? INK.axis : INK.grid} />
            <line x1={pad} x2={size - pad} y1={y(value)} y2={y(value)} stroke={value === 0 ? INK.axis : INK.grid} />
            <text x={x(value)} y={size - pad + 14} fill={INK.muted} fontSize="10" textAnchor="middle">{Number((value / unit.km).toPrecision(6))}</text>
            <text x={pad - 4} y={y(value) + 3} fill={INK.muted} fontSize="10" textAnchor="end">{Number((value / unit.km).toPrecision(6))}</text>
          </g>
        ))}
        <text x={size - pad} y={pad - 8} fill={INK.muted} fontSize="10" textAnchor="end">{unit.name} · N up</text>
        {detail.pin && (
          <circle cx={x(0)} cy={y(0)} r={AGREE_KM * scale} fill="none" stroke={INK.muted} strokeDasharray="3 4" />
        )}
        {ellipse && (
          <polygon
            points={ellipse.points().map(point => `${x(point.east_km).toFixed(1)},${y(point.north_km).toFixed(1)}`).join(' ')}
            fill={FIT}
            fillOpacity={0.08}
            stroke={FIT}
            strokeOpacity={0.7}
            strokeWidth={2}
          />
        )}
        {shown.length > 0 && <path
          d={shown.map((point, index) => `${breaks[index] ? 'M' : 'L'}${x(point.east_km).toFixed(1)},${y(point.north_km).toFixed(1)}`).join(' ')}
          fill="none" stroke={PLACE} strokeOpacity={0.75} strokeWidth={1.5} strokeDasharray="4 2"
        />}
        {detail.recent.map(fit => (
          <g key={fit.ts}>
            <circle cx={x(fit.east_km)} cy={y(fit.north_km)} r={4} fill={FIT} fillOpacity={0.75} stroke={INK.surface} strokeWidth={2} />
            <circle cx={x(fit.east_km)} cy={y(fit.north_km)} r={9} fill="transparent">
              <title>{`${fmtDateTime(fit.ts)}\n${formatKm(fit.distance_km)} from the ${reference.toLowerCase()}\n${fit.period_s.toFixed(4)} s · ${fit.bursts} bursts${describeEvidence(fit) ? `\n${describeEvidence(fit)}` : ''}`}</title>
            </circle>
          </g>
        ))}
        {shown.map((point, index) => (
          <circle key={index} cx={x(point.east_km)} cy={y(point.north_km)} r={2.5} fill={PLACE}>
            <title>{`Estimate at ${fmtDateTime(point.ts)}`}</title>
          </circle>
        ))}
        <circle cx={x(detail.place_offset.east_km)} cy={y(detail.place_offset.north_km)} r={7} fill="none" stroke={PLACE} strokeWidth={2} />
        {detail.pin && (
          <g stroke={INK.text} strokeWidth={2}>
            <line x1={x(0) - 6} x2={x(0) + 6} y1={y(0)} y2={y(0)} />
            <line x1={x(0)} x2={x(0)} y1={y(0) - 6} y2={y(0) + 6} />
            <title>Pin{detail.pin.note ? `: ${detail.pin.note}` : ''}</title>
          </g>
        )}
      </svg>
      <div className={styles.legend}>
        <span><i style={{ background: FIT }} /> fit</span>
        <span><i style={{ border: `2px solid ${PLACE}` }} /> estimated location</span>
        {ellipse && <span><i style={{ border: `2px solid ${FIT}`, borderRadius: '50%' }} /> uncertainty area</span>}
        {shown.length > 0 && <span><i style={{ borderTop: `2px dashed ${PLACE}` }} /> how the estimate moved</span>}

        {detail.pin && <span><b style={{ color: INK.text }}>+</b> pin{half >= AGREE_KM ? `, dashed circle ${formatKm(AGREE_KM)}` : ''}</span>}
      </div>
    </figure>
  )
}

// One measure per fit over time. Hover a dot for its value. minSpan is the narrowest value range
// drawn, so that ticks are never finer than format can label; the line breaks across long gaps.
function FitHistory({ title, points, format, pointFormat = format, minSpan, zero = false, dotsOnly = false, references = [], rolling = [] }) {
  const width = 360
  const height = 150
  const pad = { left: 44, right: 10, top: 10, bottom: 22 }
  if (points.length + rolling.length < (dotsOnly ? 1 : 2)) return null
  const times = [...points, ...rolling].map(point => point.ts)
  const t0 = Math.min(...times)
  const t1 = Math.max(...times)
  const values = points.map(point => point.value)
  const { low, high } = historyScale([...values, ...rolling.map(point => point.value), ...references.map(line => line.value)], { zero, minSpan })
  const ticks = niceTicks(low, high, 3)
  const yMin = ticks[0]
  const yMax = ticks[ticks.length - 1]
  const x = ts => pad.left + (ts - t0) / Math.max(t1 - t0, 1) * (width - pad.left - pad.right)
  const y = value => height - pad.bottom - (value - yMin) / (yMax - yMin) * (height - pad.top - pad.bottom)
  const breaks = historyBreaks(points)
  const path = points.map((point, index) => `${breaks[index] ? 'M' : 'L'}${x(point.ts).toFixed(1)},${y(point.value).toFixed(1)}`).join(' ')
  const rollingBreaks = rollingPlaceBreaks(rolling)
  const rollingPath = rolling.map((point, index) => `${rollingBreaks[index] ? 'M' : 'L'}${x(point.ts).toFixed(1)},${y(point.value).toFixed(1)}`).join(' ')
  return (
    <figure className={styles.figure}>
      <figcaption>
        {title}
      </figcaption>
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
            <title>{`${label}: ${pointFormat(value)}`}</title>
          </line>
        ))}
        {!dotsOnly && <path d={path} fill="none" stroke={FIT} strokeWidth={2} strokeOpacity={0.5} />}
        {points.map((point, index) => (
          <g key={`${point.ts}:${index}`}>
            <circle cx={x(point.ts)} cy={y(point.value)} r={4} fill={FIT} stroke={INK.surface} strokeWidth={2} />
            <circle cx={x(point.ts)} cy={y(point.value)} r={9} fill="transparent">
              <title>{`${fmtDateTime(point.ts)}\n${pointFormat(point.value)}`}</title>
            </circle>
          </g>
        ))}
        {rolling.length > 0 && <>
          <path d={rollingPath} fill="none" stroke={PLACE} strokeWidth={2} />
          {rolling.map((point, index) => (
            <circle key={index} cx={x(point.ts)} cy={y(point.value)} r={3} fill={PLACE}>
              <title>{`Estimate at ${fmtDateTime(point.ts)}: ${pointFormat(point.value)} from the pin`}</title>
            </circle>
          ))}
        </>}
      </svg>
      {rolling.length > 0 && <>
        <div className={styles.legend}>
          <span><i style={{ background: FIT }} /> Each fit</span>
          <span><i style={{ background: PLACE }} /> Estimated location</span>
        </div>
      </>}
      {references.length > 0 && <div className={styles.legend}>{references.map(({ label, value, colour, dash }) => (
        <span key={label}>
          <svg width="14" height="8" aria-hidden="true"><line x1="0" x2="14" y1="4" y2="4" stroke={colour} strokeDasharray={dash} /></svg>
          {' '}{label}: {pointFormat(value)}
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
              ? <FitHistory title={axis === 'east' ? 'East (+) or west (−) of the pin' : 'North (+) or south (−) of the pin'} points={points} references={references} format={format} minSpan={0.03} zero dotsOnly />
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
  const reference = detail.relative_to === 'pin' ? 'pin' : 'estimated location'
  const rolling = rollingPlacePoints(detail)
  const away = chartUnit(Math.max(0, ...recent.map(fit => fit.distance_km), ...rolling.map(point => point.value)))
  const pinCheck = detail.pin && describePinCheck(detail.pin)
  // The same spread as the map's and the KML's (from the fitted place), drawn around the pin.
  const spread = radarSpread(detail)
  const ellipse = spread?.ellipse ? shiftEllipse(spread.ellipse, detail.place_offset.east_km, detail.place_offset.north_km) : null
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
          <span style={{ color: { good: '#3fb950', warn: '#d29922', none: '#8b949e' }[sync.tone] }}>{sync.text}</span>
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
          {detail.period_s.toFixed(4)} s ({(60 / detail.period_s).toFixed(1)} rpm)
          {ppmSpread != null && recent.length > 2 && <span className={styles.detailMuted}> · fits vary by a median {Math.round(ppmSpread)} ppm</span>}
        </dd>
        <dt>Fits</dt>
        <dd>
          {detail.fits}, last {formatAgo(detail.last_seen, now)}
        </dd>
        <Fingerprint fp={detail.fingerprint} now={now} />
      </dl>
      <RadarPositionComparison radarId={radarId} detail={detail} />
      <details className={styles.recentDiagnostics}>
        <summary>Recent fits and rotation</summary>
        <div className={styles.detailCharts}>
          <FitScatter detail={detail} ellipse={ellipse} />
          <div>
            <FitHistory
              title={`Distance from the ${reference}`}
              rolling={rolling.map(point => ({ ...point, value: point.value / away.km }))}
              points={recent.map(fit => ({ ts: fit.ts, value: fit.distance_km / away.km }))}
              format={value => `${Number(value.toFixed(away.name === 'm' ? 0 : 1))} ${away.name}`}
              minSpan={0.03 / away.km}
              zero
            />
            <FitHistory
              title="Rotation of each fit, ppm from the median"
              points={ppm}
              format={value => `${value > 0 ? '+' : ''}${Math.round(value)}`}
              pointFormat={value => `${value > 0 ? '+' : ''}${value.toFixed(1)} ppm`}
              minSpan={3}
              zero
            />
          </div>
        </div>
      </details>
      <SignedFitHistory detail={detail} />
    </section>
  )
}
