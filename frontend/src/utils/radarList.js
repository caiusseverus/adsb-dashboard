import { codeName } from './codeName.js'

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

// Pins belong to radars; a code takes the pin of the radar its timing follows.
export function pinRequest(radar, pin) {
  const headers = { 'Content-Type': 'application/json' }
  const path = `/api/radar/tracks/${radar.id}/pin`
  return pin
    ? { path, options: { method: 'PUT', headers, body: JSON.stringify(pin) } }
    : { path, options: { method: 'DELETE' } }
}

// What a radar's sync measures from when it is used: its pin, which is taken
// as the truth, unless its fits sit clearly elsewhere (the backend's rule, pin.overridden),
// and else its fitted place. text completes "measures from ...".
export function timingReference(radar) {
  if (!radar.pin) return { source: 'place', text: 'its fitted place, as it has no pin' }
  if (radar.pin.overridden) {
    return {
      source: 'place',
      overrideKm: radar.pin.distance_km,
      text: `its fitted place: its fits sit ${formatKm(radar.pin.distance_km)} from its pin, far beyond their spread, so check the pin`,
    }
  }
  return { source: 'pin', text: 'its pin' }
}

// The pin editor's note on what the pin is used for.
export function pinEditorNote(radar) {
  if (!radar.timing) return 'This radar\'s sync is not used yet. The pin marks where it is, and its fits are compared with it.'
  return `This radar's sync is used, and measures from ${timingReference(radar).text}. A pin is used unless the fits sit at least 5 km and more than 3 times their spread from it.`
}

// Whether this radar's sync is used. The backend chooses one radar on each code to time its
// replies (radar.timing), measured from that radar's pin or place. Its sync is in use only while
// the worker also reports it as that one (sync.main) and locked; reports lapse after 30 s.
export function syncUse(radar) {
  if (!radar.timing) {
    return { state: 'not_used', label: 'Not used', tone: 'none', text: 'Its sync is not used yet.', title: 'its sync is worked out and shown here, but nothing uses it yet' }
  }
  const from = timingReference(radar).text
  const sync = radar.sync
  if (sync?.main && sync.usable) {
    return { state: 'used', label: 'Used', tone: 'good', text: `Its sync is used, measured from ${from}.`, title: `its sync is used to time replies, measured from ${from}` }
  }
  if (sync?.main) {
    return {
      state: 'not_locked', label: 'Chosen, not locked', tone: 'warn',
      text: `Its sync is the one chosen, measured from ${from}, but it is not locked now.`,
      title: `its sync is the one chosen to time replies, measured from ${from}, but it is not locked now, so no replies are timed from it`,
    }
  }
  return {
    state: 'unreported', label: 'Chosen, not reported', tone: 'warn',
    text: `Its sync is the one chosen, measured from ${from}, but the worker has not reported it as the one used lately.`,
    title: `its sync is the one chosen to time replies, measured from ${from}, but the worker has not reported it as the one used in the last 30 s`,
  }
}

// Where a code's timing measures from: the radar it follows, by timingReference. When that
// is the pin, the fitted place is given as the reference to compare against.
export function timedRadarSite(radars, iid) {
  const radar = radars?.find(row => row.iid === iid && row.timing)
  if (!radar) return null
  const place = { status: 'LOCALISED', lat: radar.lat, lon: radar.lon, source: 'place', label: radarLabel(radar) }
  const from = timingReference(radar)
  if (from.source === 'place') return { site: { ...place, overrideKm: from.overrideKm ?? null }, reference: null }
  return { site: { ...place, lat: radar.pin.lat, lon: radar.pin.lon, source: 'pin' }, reference: place }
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

// A radar's own sync, as the worker last reported it. The code's own state follows one radar on the
// code; each other confirmed radar is followed separately.
export function describeSync(radar) {
  const sync = radar.sync
  if (!sync) {
    return { text: radar.confirmed ? 'Not followed' : '—', tone: 'none', title: 'The worker has not reported sync for this radar lately' }
  }
  const how = sync.main ? `the code's own timing` : 'followed separately'
  const details = [
    how,
    sync.period_s != null && `period ${sync.period_s.toFixed(4)} s`,
    sync.residual_deg != null && `residual ${sync.residual_deg.toFixed(1)}°`,
    frameCount(sync),
    sync.bursts != null && `${sync.bursts} bursts held`,
    sync.ref_icao && `reference ${sync.ref_icao}`,
    !sync.main && sync.gated + sync.seeded > 0 && `${sync.gated} bursts by timing, ${sync.seeded} while starting`,
  ].filter(Boolean).join(' · ')
  if (sync.usable) {
    const jitter = sync.jitter_deg != null ? ` ±${sync.jitter_deg.toFixed(1)}°` : ''
    return { text: `Locked${jitter}`, tone: 'good', title: details }
  }
  // Not usable: say how much agreed, so holding on thin evidence (a quiet night) reads as such.
  if (sync.present) return { text: `${sync.holdover ? 'Holding' : 'Acquiring'}${frameRatio(sync)}`, tone: 'warn', title: details }
  return { text: 'Searching', tone: 'none', title: details }
}

// Fixed colours for a code's radars, in their order on the code; never cycled past the last.
export const RADAR_COLOURS = ['#d29922', '#bc8cff', '#39c5cf', '#f778ba', '#7ee787', '#ffa657']

// The confirmed radars on a code, for the position verification view: each at its place (its pin,
// or its fits when they override the pin or it has none) with its own beam model if the worker
// sent one lately. Radars beyond the colours are left out.
export function codeRadars(radars, iid) {
  return (radars ?? [])
    .filter(row => row.iid === iid && row.confirmed && row.place)
    .sort((a, b) => (a.number ?? Infinity) - (b.number ?? Infinity))
    .slice(0, RADAR_COLOURS.length)
    .map((row, index) => {
      const sync = row.sync
      const beam = sync && [sync.period_s, sync.phase_epoch_us, sync.phase_offset_deg].every(Number.isFinite) && sync.period_s > 0
        ? { periodUs: sync.period_s * 1e6, epochUs: sync.phase_epoch_us, offsetDeg: sync.phase_offset_deg, usable: Boolean(sync.usable) }
        : null
      return {
        id: row.id, label: radarLabel(row), colour: RADAR_COLOURS[index], timing: Boolean(row.timing),
        lat: row.place.lat, lon: row.place.lon, placeSource: row.place.source, periodS: row.period_s, beam,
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

// Which radar's beam pointed at an aircraft when its reply arrived: the radar with a usable beam
// whose bearing to the aircraft is nearest the beam's, within thresholdDeg. Null when none fits.
export function attributeReply(radars, aircraft, arrivalUs, thresholdDeg) {
  let best = null
  radars.forEach((radar, index) => {
    if (!radar.beam?.usable) return
    const beam = beamBearingDeg(radar.beam, arrivalUs)
    const residualDeg = ((bearingDeg(radar.lat, radar.lon, aircraft.lat, aircraft.lon) - beam + 540) % 360) - 180
    if (Math.abs(residualDeg) <= thresholdDeg && (best == null || Math.abs(residualDeg) < Math.abs(best.residualDeg))) {
      best = { index, residualDeg }
    }
  })
  return best
}

export const BURST_TURN_TOLERANCE_US = 5000

// A radar's turn length in microseconds: its sync's period when usable, else the period of its fits.
export function radarTurnUs(radar) {
  return radar.beam?.usable ? radar.beam.periodUs : radar.periodS * 1e6
}

// The radar each of one aircraft's bursts belongs to, judged from the bursts alone: a burst is a radar's
// when the aircraft has another burst a whole number of that radar's turns away (1 to maxTurns), within
// toleranceUs. Null when no radar fits, or when two fit about equally well. Returned in input order.
export function burstRadarIndexes(radars, arrivalsUs, { toleranceUs = BURST_TURN_TOLERANCE_US, maxTurns = 6 } = {}) {
  const turns = (radars ?? []).map(radarTurnUs)
  const order = arrivalsUs.map((t, index) => [Number(t), index]).filter(([t]) => Number.isFinite(t)).sort((a, b) => a[0] - b[0])
  const result = new Array(arrivalsUs.length).fill(null)
  order.forEach(([t, original], pos) => {
    let best = Infinity
    let second = Infinity
    let bestIndex = null
    turns.forEach((turnUs, radarIndex) => {
      if (!(turnUs > 0)) return
      let error = Infinity
      for (const step of [-1, 1]) {
        for (let j = pos + step; j >= 0 && j < order.length; j += step) {
          const gap = Math.abs(order[j][0] - t)
          if (gap > maxTurns * turnUs + toleranceUs) break
          const k = Math.round(gap / turnUs)
          if (k >= 1) error = Math.min(error, Math.abs(gap - k * turnUs))
        }
      }
      if (error < best) {
        second = best
        best = error
        bestIndex = radarIndex
      } else if (error < second) {
        second = error
      }
    })
    if (best <= toleranceUs && !(second <= toleranceUs && second < 2 * best)) result[original] = bestIndex
  })
  return result
}
