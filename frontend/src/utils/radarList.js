import { codeName } from './codeName.js'
import { describeReason } from './radarTiming.js'

export function radarLabel(radar) {
  return radar.number == null ? codeName(radar.iid) : `${codeName(radar.iid)}/${radar.number}`
}

export function formatKm(km) {
  if (km == null) return '—'
  return km < 1 ? `${Math.round(km * 1000)} m` : `${km.toFixed(1)} km`
}

export function formatAgo(ts, now) {
  const minutes = Math.max(0, Math.floor((now - ts) / 60))
  if (minutes < 1) return 'just now'
  if (minutes < 60) return `${minutes} min ago`
  if (minutes < 48 * 60) return `${Math.floor(minutes / 60)} h ago`
  return `${Math.floor(minutes / 1440)} days ago`
}

// text is the whole description; note and measure are its two parts, so a table can shorten
// a long pin name without losing the distance.
export function describePin(radar) {
  if (!radar.pin) return { text: 'No pin', tone: 'none', note: null, measure: 'No pin' }
  const name = radar.pin.note ? `${radar.pin.note}, ` : ''
  const tone = radar.pin.agrees && !radar.pin.fits_elsewhere ? 'good' : 'warn'
  const elsewhere = radar.pin.fits_elsewhere ? ', fits sit elsewhere' : ''
  const measure = `${formatKm(radar.pin.distance_km)} from pin${elsewhere}`
  return { text: `${name}${measure}`, tone, note: radar.pin.note || null, measure }
}

// The radars worth showing, apart from the copies: a busy radar's replies, damaged in reception,
// can put it on a second code as well (ghost_of names the radar copied).
export function splitCopies(tracks) {
  return { radars: tracks.filter(radar => !radar.ghost_of), copies: tracks.filter(radar => radar.ghost_of) }
}

// What was left out, for the header: a count, and each copy with its source as the tooltip.
export function describeCopies(copies) {
  if (!copies?.length) return null
  return {
    text: `${copies.length} ${copies.length === 1 ? 'copy' : 'copies'} hidden`,
    title: `Damaged replies of a radar one code bit away, not radars of their own: ${copies.map(copy => `${radarLabel(copy)} copies ${radarLabel(copy.ghost_of)}`).join(', ')}`,
  }
}

export function countRadars(radars) {
  const confirmed = radars.filter(radar => radar.confirmed)
  const codes = new Set(confirmed.map(radar => radar.iid)).size
  return `${confirmed.length} confirmed on ${codes} code${codes === 1 ? '' : 's'} · ${radars.length - confirmed.length} tentative`
}

// Takes "52.3316, 4.7178", as copied from a map. Returns null if it is not a position.
export function parsePosition(text) {
  const match = /^\s*(-?\d+(?:\.\d+)?)\s*[,\s]\s*(-?\d+(?:\.\d+)?)\s*$/.exec(text)
  if (!match) return null
  const [lat, lon] = [Number(match[1]), Number(match[2])]
  return Math.abs(lat) <= 90 && Math.abs(lon) <= 180 ? { lat, lon } : null
}

// A place picked on the map, as the pin editor's text: five decimals (about a metre),
// the longitude brought back within ±180 if the map was panned round the world.
export function formatPosition(lat, lon) {
  const wrapped = ((((lon + 180) % 360) + 360) % 360) - 180
  return `${lat.toFixed(5)}, ${wrapped.toFixed(5)}`
}

// Pins belong to radars, each used by that radar's own sync.
export function pinRequest(radar, pin) {
  const headers = { 'Content-Type': 'application/json' }
  const path = `/api/radar/tracks/${radar.id}/pin`
  return pin
    ? { path, options: { method: 'PUT', headers, body: JSON.stringify(pin) } }
    : { path, options: { method: 'DELETE' } }
}

// A displayed pin or fit may have changed since the worker adopted a site.
// The sync's own origin is the only position safe to pair with that model.
function reportedOrigin(sync) {
  const origin = sync?.origin
  if (!origin || !['fits', 'pin'].includes(origin.source) || !origin.generation
    || !Number.isFinite(origin.adopted_at) || !Number.isFinite(new Date(origin.adopted_at * 1000).getTime())
    || !Number.isFinite(origin.lat) || Math.abs(origin.lat) > 90
    || !Number.isFinite(origin.lon) || Math.abs(origin.lon) > 180) return null
  return origin
}

export function timingReference(radar) {
  const origin = reportedOrigin(radar.sync)
  if (!origin) return { source: null, text: 'No current timing origin reported by the worker' }
  const requested = radar.pin ?? radar
  // The backend sends fitted sites rounded to four decimals, pins at full precision.
  const tolerance = radar.pin ? 0 : 0.00005 + Number.EPSILON * 180
  const mismatch = (origin.source === 'pin') !== Boolean(radar.pin)
    || Math.abs(requested.lat - origin.lat) > tolerance || Math.abs(requested.lon - origin.lon) > tolerance
  const label = origin.source === 'pin' ? 'pin' : 'fitted place'
  const at = new Date(origin.adopted_at * 1000).toISOString()
  const note = mismatch ? '; differs from the current ' + (radar.pin ? 'pin' : 'fitted place') : ''
  return {
    source: origin.source, mismatch,
    text: `Worker timing origin: ${label} at ${formatPosition(origin.lat, origin.lon)}, revision ${origin.generation}, adopted ${at}${note}`,
  }
}

export function pinEditorNote(radar) {
  return `${timingReference(radar).text}. A manual pin stays authoritative until edited or removed. Conflicting fits trigger a warning.`
}

// The sync's frames: those that agreed with its timing, of all it tested.
function frameCount(sync) {
  if (sync.rejected_frames == null) return `${sync.sync_frames} sync frames`
  return `${sync.sync_frames} of ${sync.sync_frames + sync.rejected_frames} frames agreed`
}

function frameRatio(sync) {
  if (sync.rejected_frames == null || sync.sync_frames == null) return ''
  return ` · ${sync.sync_frames}/${sync.sync_frames + sync.rejected_frames} frames`
}

// A radar's own sync, as the worker last reported it. Every confirmed radar is followed by its own
// lane; none is the code's own (stage 3, 15 Dec 2026).
export function describeSync(radar) {
  const sync = radar.sync
  // In the disciplined mode the phase and usability are the disciplined model's; frame counts
  // and jitter stay the lane sync's, so they are not shown as the model's.
  const model = sync?.sync_model === 'disciplined'
  if (!sync) {
    return { text: radar.confirmed ? 'Not followed' : '—', tone: 'none', title: 'The worker has not reported sync for this radar lately' }
  }
  const details = [
    model && 'timing from the disciplined model',
    sync.period_s != null && `period ${sync.period_s.toFixed(4)} s`,
    sync.residual_deg != null && `${model ? 'fit' : 'residual'} ${sync.residual_deg.toFixed(1)}°`,
    `${model ? 'lane sync: ' : ''}${frameCount(sync)}`,
    sync.bursts != null && `${model ? 'lane sync ' : ''}${sync.bursts} bursts held`,
    sync.ref_icao && `${model ? 'lane sync ' : ''}reference ${sync.ref_icao}`,
    sync.gated + sync.seeded > 0 && `${sync.gated} bursts placed, ${sync.seeded} while starting`,
  ].filter(Boolean).join(' · ')
  if (sync.usable) {
    const jitter = sync.jitter_deg != null ? ` ±${sync.jitter_deg.toFixed(1)}°` : ''
    return { text: model ? 'Locked · model' : `Locked${jitter}`, tone: 'good', title: details }
  }
  // Report the worker's reason when available; don't infer a cause from missing
  // telemetry, frame counts, or the radar's positional quality.
  const reason = describeReason(sync.not_usable)
  const extra = reason ? { reason } : {}
  if (sync.present) return { text: `${sync.holdover ? 'Holding' : 'Acquiring'}${model ? '' : frameRatio(sync)}`, tone: 'warn', title: details, ...extra }
  return { text: 'Searching', tone: 'none', title: details, ...extra }
}

// Keep the original colours for permanent radar numbers 1–6.
export const RADAR_COLOURS = ['#d29922', '#bc8cff', '#39c5cf', '#f778ba', '#7ee787', '#ffa657']

function radarColour(row, index) {
  const numbered = Number.isInteger(row.number) && row.number > 0
  if (numbered && row.number <= RADAR_COLOURS.length) return RADAR_COLOURS[row.number - 1]
  // Stable across changing lists. Spread nearby numbers around the hue wheel
  // rather than recycling the first six. Text labels also identify radars.
  const n = numbered ? row.number - RADAR_COLOURS.length - 1
    : Number.isSafeInteger(row.id) ? row.id : index
  const hue = (213 + n * 137.507764) % 360
  return `hsl(${hue.toFixed(4)}, 72%, ${68 + (n % 3) * 4}%)`
}

// Keep the marker for older workers, but never invent an origin for a beam.
// Each immutable verification revision carries its model and origin together.
export function codeRadars(radars, iid) {
  return (radars ?? [])
    .filter(row => row.iid === iid && row.confirmed && row.place)
    .sort((a, b) => ((a.number ?? Infinity) - (b.number ?? Infinity)) || a.id - b.id)
    .map((row, index) => {
      const sync = row.sync
      const origin = reportedOrigin(sync)
      const place = origin ?? row.place
      const beam = origin && [sync.period_s, sync.phase_epoch_us, sync.phase_offset_deg].every(Number.isFinite) && sync.period_s > 0
        ? {
          periodUs: sync.period_s * 1e6, epochUs: sync.phase_epoch_us, offsetDeg: sync.phase_offset_deg, usable: Boolean(sync.usable),
          // the disciplined model's beam, not the lane sync's (RADAR_CORE_SYNC_MODE)
          ...(sync.sync_model === 'disciplined' ? { model: true } : {}),
        }
        : null
      return {
        id: row.id, label: radarLabel(row), colour: radarColour(row, index),
        lat: place.lat, lon: place.lon, placeSource: place.source, periodS: row.period_s, beam,
        originGeneration: origin?.generation ?? null, originAdoptedAt: origin?.adopted_at ?? null,
      }
    })
}

// Where a radar's beam points at an arrival time, in degrees clockwise from north.
export function beamBearingDeg(beam, arrivalUs) {
  if (!beam || !Number.isFinite(arrivalUs)) return null
  const turns = (arrivalUs - beam.epochUs) / beam.periodUs
  return (((turns - Math.floor(turns)) * 360 + beam.offsetDeg) % 360 + 360) % 360
}

export function bearingDeg(lat1, lon1, lat2, lon2) {
  const p1 = lat1 * Math.PI / 180
  const p2 = lat2 * Math.PI / 180
  const dl = (lon2 - lon1) * Math.PI / 180
  const x = Math.cos(p1) * Math.sin(p2) - Math.sin(p1) * Math.cos(p2) * Math.cos(dl)
  const y = Math.sin(dl) * Math.cos(p2)
  return (Math.atan2(y, x) * 180 / Math.PI + 360) % 360
}

const COMPASS = ['N', 'NE', 'E', 'SE', 'S', 'SW', 'W', 'NW']

// How far a place is from the receiver and which way: "312 km at 128° (SE) from the receiver".
// Null without a receiver position or a place.
export function fromReceiver(receiver, lat, lon) {
  if (!receiver || ![receiver.lat, receiver.lon, lat, lon].every(Number.isFinite)) return null
  const p1 = receiver.lat * Math.PI / 180
  const p2 = lat * Math.PI / 180
  const a = Math.sin((p2 - p1) / 2) ** 2 + Math.cos(p1) * Math.cos(p2) * Math.sin((lon - receiver.lon) * Math.PI / 360) ** 2
  const km = 2 * 6371.0088 * Math.asin(Math.min(1, Math.sqrt(a)))
  const deg = bearingDeg(receiver.lat, receiver.lon, lat, lon)
  const text = `${km < 10 ? km.toFixed(1) : Math.round(km)} km at ${Math.round(deg) % 360}° (${COMPASS[Math.round(deg / 45) % 8]}) from the receiver`
  return { km, deg, text }
}

// Signed clockwise bearing residual, as the worker reports it: observed
// minus predicted in (-180, 180]. The opposite beam is always +180°.
export function signedBearingResidual(observed, predicted) {
  if (!Number.isFinite(observed) || !Number.isFinite(predicted)) return NaN
  const offset = (observed - predicted) % 360
  if (offset <= -180) return offset + 360
  if (offset > 180) return offset - 360
  return Object.is(offset, -0) ? 0 : offset
}

// Which radar's beam pointed at an aircraft when its reply arrived: the radar with a usable beam
// whose bearing to the aircraft is nearest the beam's, within thresholdDeg. Null when none fits.
export function attributeReply(radars, aircraft, arrivalUs, thresholdDeg) {
  let best = null
  radars.forEach((radar, index) => {
    if (!radar.beam?.usable) return
    const beam = beamBearingDeg(radar.beam, arrivalUs)
    if (!Number.isFinite(beam)) return
    const residualDeg = signedBearingResidual(bearingDeg(radar.lat, radar.lon, aircraft.lat, aircraft.lon), beam)
    if (Math.abs(residualDeg) <= thresholdDeg && (best == null || Math.abs(residualDeg) < Math.abs(best.residualDeg))) {
      best = { index, residualDeg }
    }
  })
  return best
}

