import RadarPositionComparison from './RadarPositionComparison'
import { useEffect, useRef, useState } from 'react'
import {
  beamIsUncertain, describeBeam, describeEllipse, describeEvidence, describeFitEvidence, describeOffset, describePeaks, describePinCheck, describeSpacing, historyBreaks, historyScale, median, niceTicks, periodPpm, scatterExtentKm, staggerPeaks,
} from '../utils/radarDetail'
import { describePlace, describeSync, formatAgo, formatKm, radarLabel, timingReference } from '../utils/radarList'
import { radarSpread, shiftEllipse } from '../utils/radarEllipses'
import { describeRotation } from '../utils/rotation'
import { describeEvent, formatEventTime } from '../utils/radarHistory'
import { useRadarHistory } from '../hooks/useRadarEvents'
import { useRadarTracks } from '../hooks/useRadarTracks'
import pageStyles from '../pages/RadarPage.module.css'
import styles from './RadarListPanel.module.css'
import { rollingPlacePoints, rollingPlaceBreaks, rollingPlaceTrail } from '../utils/radarRollingPlace'
import { radarSignedOffsets } from '../utils/radarSignedOffsets'
import { confidenceRows } from '../utils/radarConfidence'

const API_BASE = import.meta.env.PROD ? '' : 'http://localhost:8000'
const AGREE_KM = 5
const INK = { text: '#c9d1d9', muted: '#8b949e', grid: '#21262d', axis: '#30363d', surface: '#0d131a' }
const FIT = '#bc8cff'
const PLACE = '#f0883e'
const READ_TIMEOUT_MS = 20_000 // a stalled read fails, so the next poll can try again

// Reads one radar's detail, and again whenever refreshKey changes (each list poll). A refresh
// never cancels a read still under way, or a slow read would never finish: it is skipped. Only
// another radar or closing the panel cancels.
function useRadarDetail(radarId, refreshKey) {
  // loadedAt: when the detail shown was read, so a failed refresh can say how old it is.
  const [state, setState] = useState({ detail: null, failed: false, loadedAt: null })
  const controllerRef = useRef(null)
  const inflightRef = useRef(false)
  useEffect(() => {
    const controller = new AbortController()
    controllerRef.current = controller
    inflightRef.current = false
    return () => controller.abort()
  }, [radarId])
  useEffect(() => {
    const controller = controllerRef.current
    if (!controller || controller.signal.aborted || inflightRef.current) return
    inflightRef.current = true
    fetch(`${API_BASE}/api/radar/tracks/${radarId}`, { signal: AbortSignal.any([controller.signal, AbortSignal.timeout(READ_TIMEOUT_MS)]) })
      .then(response => {
        if (!response.ok) throw new Error(`HTTP ${response.status}`)
        return response.json()
      })
      .then(detail => setState({ detail, failed: false, loadedAt: Date.now() }))
      .catch(() => {
        if (!controller.signal.aborted) setState(previous => ({ ...previous, failed: true }))
      })
      .finally(() => {
        if (controllerRef.current === controller) inflightRef.current = false
      })
  }, [radarId, refreshKey])
  return state
}

const CONFIDENCE_TONES = { good: '#3fb950', warn: '#d29922', none: '#8b949e' }

// This radar's own entries in the change history, newest first.
function RadarHistoryList({ radarId }) {
  const { events, failed } = useRadarHistory(radarId)
  const now = Date.now() / 1000
  return (
    <div className={styles.history}>
      <strong>History</strong>
      {failed && !events && <span className={styles.detailMuted}> · could not be read</span>}
      {events && events.length === 0 && <span className={styles.detailMuted}> · no changes recorded for this radar yet</span>}
      {events && events.length > 0 && (
        <ul>
          {events.map(event => (
            <li key={event.id}>
              <span className={styles.detailMuted}>{formatEventTime(event.ts, now)}</span> {describeEvent(event)}
            </li>
          ))}
        </ul>
      )}
    </div>
  )
}

function timeLabel(ts, spanS) {
  const date = new Date(ts * 1000)
  return spanS < 86400
    ? date.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })
    : date.toLocaleDateString([], { day: 'numeric', month: 'short' })
}

// Fits around the pin (or the fitted place), in km. North is up.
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
  const ticks = niceTicks(-half, half, 4).filter(value => Math.abs(value) <= half)
  const reference = detail.relative_to === 'pin' ? 'Pin' : 'Fitted place'
  return (
    <figure className={styles.figure}>
      <figcaption>Recent fits, km from the {detail.relative_to === 'pin' ? 'pin' : 'fitted place'}</figcaption>
      {trail.length > 0 && <label>
        <input type="checkbox" checked={showTrail} onChange={event => setShowTrail(event.target.checked)} />
        {' '}Show fitted place trail
      </label>}
      <svg viewBox={`0 0 ${size} ${size}`} width={size} height={size} role="img" aria-label={`${detail.recent.length} recent fits around the ${reference.toLowerCase()}`}>
        {ticks.map(value => (
          <g key={value}>
            <line x1={x(value)} x2={x(value)} y1={pad} y2={size - pad} stroke={value === 0 ? INK.axis : INK.grid} />
            <line x1={pad} x2={size - pad} y1={y(value)} y2={y(value)} stroke={value === 0 ? INK.axis : INK.grid} />
            <text x={x(value)} y={size - pad + 14} fill={INK.muted} fontSize="10" textAnchor="middle">{value}</text>
            <text x={pad - 4} y={y(value) + 3} fill={INK.muted} fontSize="10" textAnchor="end">{value}</text>
          </g>
        ))}
        <text x={size - pad} y={pad - 8} fill={INK.muted} fontSize="10" textAnchor="end">km · N up</text>
        {detail.pin && (
          <circle cx={x(0)} cy={y(0)} r={AGREE_KM * scale} fill="none" stroke={INK.muted} strokeDasharray="3 4">
            <title>Within {AGREE_KM} km of the pin, a radar's place agrees with it</title>
          </circle>
        )}
        {ellipse && (
          <polygon
            points={ellipse.points().map(point => `${x(point.east_km).toFixed(1)},${y(point.north_km).toFixed(1)}`).join(' ')}
            fill={FIT}
            fillOpacity={0.08}
            stroke={FIT}
            strokeOpacity={0.7}
            strokeWidth={2}
          >
            <title>{`Where about 9 in 10 of these fits land: ${ellipse.inside} of ${ellipse.total} inside.\nShaped by the bulk of the fits, so a stray one doesn't stretch it.\nThe spread of single fits, not how well their middle is known.`}</title>
          </polygon>
        )}
        {shown.length > 0 && <path
          d={shown.map((point, index) => `${breaks[index] ? 'M' : 'L'}${x(point.east_km).toFixed(1)},${y(point.north_km).toFixed(1)}`).join(' ')}
          fill="none" stroke={PLACE} strokeOpacity={0.75} strokeWidth={1.5} strokeDasharray="4 2"
        />}
        {detail.recent.map(fit => (
          <g key={fit.ts}>
            <circle cx={x(fit.east_km)} cy={y(fit.north_km)} r={4} fill={FIT} fillOpacity={0.75} stroke={INK.surface} strokeWidth={2} />
            <circle cx={x(fit.east_km)} cy={y(fit.north_km)} r={9} fill="transparent">
              <title>{`${new Date(fit.ts * 1000).toLocaleString()}\n${formatKm(fit.distance_km)} from the ${reference.toLowerCase()}\n${fit.period_s.toFixed(4)} s · ${fit.bursts} bursts${describeEvidence(fit) ? `\n${describeEvidence(fit)}` : ''}`}</title>
            </circle>
          </g>
        ))}
        {shown.map((point, index) => (
          <circle key={index} cx={x(point.east_km)} cy={y(point.north_km)} r={2.5} fill={PLACE}>
            <title>{`Fitted place observed ${new Date(point.ts * 1000).toLocaleString()}`}</title>
          </circle>
        ))}
        <circle cx={x(detail.place_offset.east_km)} cy={y(detail.place_offset.north_km)} r={7} fill="none" stroke={PLACE} strokeWidth={2}>
          <title>{`Fitted place: ${describePlace(detail)}`}</title>
        </circle>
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
        <span><i style={{ border: `2px solid ${PLACE}` }} /> fitted place</span>
        {ellipse && <span><i style={{ border: `2px solid ${FIT}`, borderRadius: '50%' }} /> fit spread</span>}
        {shown.length > 0 && <span><i style={{ borderTop: `2px dashed ${PLACE}` }} /> observed fitted place trail</span>}

        {detail.pin && <span><b style={{ color: INK.text }}>+</b> pin{half >= AGREE_KM ? `, dashed circle ${AGREE_KM} km` : ''}</span>}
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
  const flat = points.length > 1 && values.every(value => value === values[0])
    && rolling.every(point => point.value === rolling[0].value)
  const ticks = niceTicks(low, high, 3)
  const yMin = ticks[0]
  const yMax = ticks[ticks.length - 1]
  const x = ts => pad.left + (ts - t0) / Math.max(t1 - t0, 1) * (width - pad.left - pad.right)
  const y = value => height - pad.bottom - (value - yMin) / (yMax - yMin) * (height - pad.top - pad.bottom)
  const breaks = historyBreaks(points)
  const path = points.map((point, index) => `${breaks[index] ? 'M' : 'L'}${x(point.ts).toFixed(1)},${y(point.value).toFixed(1)}`).join(' ')
  const gaps = breaks.filter(Boolean).length - 1
  const rollingBreaks = rollingPlaceBreaks(rolling)
  const rollingPath = rolling.map((point, index) => `${rollingBreaks[index] ? 'M' : 'L'}${x(point.ts).toFixed(1)},${y(point.value).toFixed(1)}`).join(' ')
  return (
    <figure className={styles.figure}>
      <figcaption>
        {title}
        {flat && <span className={styles.detailMuted}> · no measurable variation</span>}
        {!dotsOnly && gaps > 0 && <span className={styles.detailMuted}>{` · line broken at ${gaps === 1 ? 'a gap' : `${gaps} gaps`} without fits`}</span>}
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
            <title>{`${label}: ${pointFormat(value)} (snapshot)`}</title>
          </line>
        ))}
        {!dotsOnly && <path d={path} fill="none" stroke={FIT} strokeWidth={2} strokeOpacity={0.5} />}
        {points.map((point, index) => (
          <g key={`${point.ts}:${index}`}>
            <circle cx={x(point.ts)} cy={y(point.value)} r={4} fill={FIT} stroke={INK.surface} strokeWidth={2} />
            <circle cx={x(point.ts)} cy={y(point.value)} r={9} fill="transparent">
              <title>{`${new Date(point.ts * 1000).toLocaleString()}\n${pointFormat(point.value)}`}</title>
            </circle>
          </g>
        ))}
        {rolling.length > 0 && <>
          <path d={rollingPath} fill="none" stroke={PLACE} strokeWidth={2} />
          {rolling.map((point, index) => (
            <circle key={index} cx={x(point.ts)} cy={y(point.value)} r={3} fill={PLACE}>
              <title>{`Fitted place observed at ${new Date(point.ts * 1000).toLocaleString()}: ${pointFormat(point.value)} from the current pin`}</title>
            </circle>
          ))}
        </>}
      </svg>
      {rolling.length > 0 && <>
        <div className={styles.legend}>
          <span><i style={{ background: FIT }} /> Individual fit distance</span>
          <span><i style={{ background: PLACE }} /> Recorded fitted-place distance</span>
        </div>
        <p className={styles.detailMuted}>
          Both use the current pin. Orange starts when recording began; times are when the centre was observed.
          Orange lines break across restarts, backward clock steps, changes in the fit models used, and gaps longer than two hours.
        </p>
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
      <summary>Signed fit offsets from the pin</summary>
      <p className={styles.detailMuted}>
        Zero is the current pin on both charts. Positive means east or north; negative means west or south.
        Dots are individual fits at their recorded times. Dashed lines show current estimates only.
      </p>
      <div className={styles.detailCharts}>
        {series.map(({ axis, points, references }) => (
          <div key={axis}>
            {points.length > 0
              ? <FitHistory title={`Signed ${axis} offset`} points={points} references={references} format={format} minSpan={0.03} zero dotsOnly />
              : <p className={styles.detailMuted}>No signed {axis} observations available.</p>}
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
        <dt>Pulses</dt>
        <dd className={styles.detailMuted}>Not reported yet: the worker sends them after each period search.</dd>
      </>
    )
  }
  const stagger = staggerPeaks(fp)
  return (
    <>
      <dt title="The commonest time between one aircraft's replies. 'Above chance' is the share of gaps at its multiples, less what chance would put there; short spacings score lower even when every gap fits">Pulse spacing</dt>
      <dd>
        {describeSpacing(fp)}
        {fp.above_chance != null && <span className={styles.detailMuted}> · fits {Math.round(fp.above_chance * 100)} % of gaps above chance</span>}
        {fp.steady === false && <span style={{ color: '#d29922' }}> · was {fp.previous_spacing_ms.toFixed(2)} ms last search</span>}
        {fp.steady === true && <span className={styles.detailMuted}> · same as last search</span>}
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

// from: its distance and bearing from the receiver (fromReceiver), or null.
export default function RadarDetail({ radarId, refreshKey, onClose, onEditPin, from = null }) {
  const { detail: read, failed, loadedAt } = useRadarDetail(radarId, refreshKey)
  // The detail is read a little after the list; its sync comes from the list, so that both show one state.
  const listed = useRadarTracks().radars?.find(radar => radar.id === radarId)
  const detail = read && listed ? { ...read, sync: listed.sync } : read
  if (failed && !detail) {
    return <div className={styles.error} role="status">This radar's detail could not be loaded. It is tried again when the list of radars next refreshes.</div>
  }
  if (!detail) return <div className={pageStyles.empty}>Loading radar…</div>
  const now = Date.now() / 1000
  const recent = detail.recent
  const ppm = periodPpm(recent)
  const ppmSpread = median(ppm.map(point => Math.abs(point.value)))
  const bursts = median(recent.map(fit => fit.bursts))
  const reference = detail.relative_to === 'pin' ? 'pin' : 'fitted place'
  const rolling = rollingPlacePoints(detail)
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
            {' '}· {detail.ghost_of ? `copy of ${radarLabel(detail.ghost_of)}` : detail.confirmed ? 'confirmed' : 'tentative'}
            {from ? ` · ${from.text}` : ''}
          </span>
        </div>
        <div className={styles.editorButtons}>
          {onEditPin && (
            <button type="button" className={pageStyles.actionButton} onClick={onEditPin} title="Place the pin on the satellite map">
              {detail.pin ? 'Edit pin' : 'Set pin'}
            </button>
          )}
          <button type="button" className={pageStyles.actionButton} onClick={onClose}>Close</button>
        </div>
      </div>
      {failed && (
        <div className={styles.error} role="status">
          {`Not refreshed: this is the detail as read at ${new Date(loadedAt).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })}. It is tried again when the list of radars next refreshes.`}
        </div>
      )}
      {(() => {
        const evidence = describeFitEvidence(detail)
        const timing = `${timingReference(detail).text}.`
        return (
          <p className={styles.evidence} title="Recent fits are the ones charted below. Spread is the median distance of those fits from their own median: half lie within it">
            {evidence.length ? `${evidence.join(' · ')}. ` : 'No usable fits yet. '}{timing}
          </p>
        )
      })()}
      <ul className={styles.confidence} aria-label="Confidence, by what it is in">
        {confidenceRows(detail, now).map(item => (
          <li key={item.label}>
            <span className={styles.confidenceLabel}>{item.label}</span>
            <span style={{ color: CONFIDENCE_TONES[item.tone] }}>{item.state}</span>
            <span className={styles.confidenceEvidence}>{item.evidence}</span>
          </li>
        ))}
      </ul>
      <dl className={styles.facts}>
        <dt>Fitted place</dt>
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
        <dt title="This radar's own sync, from the worker">Sync</dt>
        <dd>
          <span style={{ color: { good: '#3fb950', warn: '#d29922', none: '#8b949e' }[sync.tone] }}>{sync.text}</span>
          {detail.sync && <span className={styles.detailMuted}> · {sync.title}</span>}
        </dd>
        <dt>Against the pin</dt>
        <dd>
          {detail.pin
            ? <span style={{ color: pinCheck.tone === 'good' ? '#3fb950' : '#d29922' }}>{describeOffset(detail.place_offset, 'pin')}{pinCheck.text}</span>
            : 'No pin. Set one from satellite imagery to check the fit.'}
        </dd>
        <dt title="Half of the recent fits lie within this distance of their own median">Spread</dt>
        <dd>{formatKm(detail.spread_km)}</dd>
        <dt title="The spread of the recent fits: where about 9 in 10 of them land, shaped by the bulk so a stray fit does not stretch it. It says where one fit tends to fall, not how well their middle is known">Fit spread</dt>
        <dd>
          {ellipse ? describeEllipse(ellipse) : spread?.noSpread ?? 'No fits'}
          {spread?.pin?.inside === true && <span className={styles.detailMuted}> · {spread.pin.text}</span>}
          {spread?.pin?.inside === false && <span style={{ color: '#d29922' }}> · {spread.pin.text}: the fits sit to one side of it</span>}
        </dd>
        <dt>Period</dt>
        <dd>
          <span title="A timing error of 1 ms is 1/(ms per degree) degrees of this radar's sweep">{detail.period_s.toFixed(4)} s ({describeRotation(detail.period_s)})</span>
          {ppmSpread != null && recent.length > 2 && <span className={styles.detailMuted}> · fits vary by a median {Math.round(ppmSpread)} ppm</span>}
        </dd>
        <dt>Fits</dt>
        <dd>
          {detail.fits} in all, the last {recent.length} shown · median {Math.round(bursts)} bursts each · last {formatAgo(detail.last_seen, now)}
          {detail.set_aside_fits > 0 && (
            <span className={styles.detailMuted} title="Fits from before the latest change to the site fitter are left out of the place, spread and charts once the new fitter has made 10">
              {' '}· {detail.set_aside_fits} older-fitter {detail.set_aside_fits === 1 ? 'fit' : 'fits'} set aside
            </span>
          )}
        </dd>
        <Fingerprint fp={detail.fingerprint} now={now} />
      </dl>
      <RadarPositionComparison radarId={radarId} detail={detail} />
      <details className={styles.recentDiagnostics}>
        <summary>Recent fits, fitted place and rotation period</summary>
        <div className={styles.detailCharts}>
          <FitScatter detail={detail} ellipse={ellipse} />
          <div>
            <FitHistory
              title={rolling.length > 0 ? 'Fit and fitted-place distance from the current pin' : `Each fit's distance from the ${reference}`}
              rolling={rolling}
              points={recent.map(fit => ({ ts: fit.ts, value: fit.distance_km }))}
              format={value => (value < 1 && value > 0 ? `${Math.round(value * 1000)} m` : `${value.toFixed(1)} km`)}
              minSpan={0.03}
              zero
            />
            <FitHistory
              title="Each fit's period, ppm from the median"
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
      <p className={styles.detailMuted}>
        Only usable fits reach this page. A gap means this radar had none then: no search ran, the search did not
        find it, or its fit was refused; the page cannot tell which. The pulse figures come from the bursts that fit
        this radar's period and no other, in the latest search.
      </p>
      <RadarHistoryList radarId={radarId} />
    </section>
  )
}
