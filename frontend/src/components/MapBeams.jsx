import { useEffect, useMemo, useRef, useState } from 'react'
import L from 'leaflet'
import { useContacts } from '../hooks/useContacts'
import { useHorizons } from '../hooks/useHorizons'
import { useRadarTracks } from '../hooks/useRadarTracks'
import { normalizeTimingEvent } from '../hooks/useTimingEventBuffer'
import { useTimingEventStream } from '../hooks/useTimingEventStream'
import { advanceFieldClock } from '../utils/messageField'
import {
  addHits, aircraftContacts, answeredBy, beamLength, beamOutline, beamSites, contactsByAddress, growReach, inSight, litHits,
  radarContacts, reachNm, sightAltitude, sightOutline, sitesByCode,
} from '../utils/mapBeams'
import styles from './MapBeams.module.css'
import { BG, NEUTRAL } from '../utils/theme'

const FLASH_US = 900_000 // how long an aircraft's ring stays
const GLOW_US = 500_000 // how long a beam stays bright after an answer
const STALE_MS = 2000
const LIST_OLD_MS = 60_000 // beams turned on with older timing than this have drifted
const NONE = []
const DASHES = [5, 4] // questions by address, against a full line for general calls

function draw(canvas, map, { sites, shown, hits, reach, ranges, aircraft, lit, marks, lines }, timeUs) {
  const { x: width, y: height } = map.getSize()
  const scale = Math.min(2, window.devicePixelRatio || 1)
  if (canvas.width !== Math.round(width * scale) || canvas.height !== Math.round(height * scale)) {
    canvas.width = Math.round(width * scale)
    canvas.height = Math.round(height * scale)
    canvas.style.width = `${width}px`
    canvas.style.height = `${height}px`
  }
  // The pane moves with the map as it is dragged; the canvas stays over the window.
  L.DomUtil.setPosition(canvas, map.containerPointToLayerPoint([0, 0]))
  const ctx = canvas.getContext('2d')
  ctx.setTransform(scale, 0, 0, scale, 0, 0)
  ctx.clearRect(0, 0, width, height)

  const answered = new Map()
  const flashes = []
  let from = hits.length
  while (from > 0 && timeUs - hits[from - 1].us <= FLASH_US) from--
  for (const hit of litHits(hits.slice(from), aircraft, lit).reverse()) {
    const age = timeUs - hit.us
    if (age < 0) continue // arrived, but the picture is not there yet
    if (!answered.has(hit.drawId)) answered.set(hit.drawId, age)
    if (hit.first) flashes.push([hit, age])
  }

  const colours = new Map()
  for (const site of sites) {
    if (site.drawId !== site.id || (shown && !shown.has(site.id))) continue
    colours.set(site.id, site.colour)
    const points = beamOutline(site, timeUs, beamLength(ranges?.[site.id], reachNm(reach, site.id)))?.map(point => map.latLngToContainerPoint(point))
    if (!points) continue
    const xs = points.map(p => p.x)
    const ys = points.map(p => p.y)
    if (Math.max(...xs) < 0 || Math.min(...xs) > width || Math.max(...ys) < 0 || Math.min(...ys) > height) continue
    const [origin] = points
    const length = Math.max(1, ...points.map(p => Math.hypot(p.x - origin.x, p.y - origin.y)))
    const fade = ctx.createRadialGradient(origin.x, origin.y, 0, origin.x, origin.y, length)
    fade.addColorStop(0, site.colour)
    fade.addColorStop(1, site.colour.replace('hsl(', 'hsla(').replace(')', ranges?.[site.id] ? ', 0.4)' : ', 0)')) // a limit in sight has to show
    ctx.fillStyle = fade
    const glow = Math.max(0, 1 - (answered.get(site.id) ?? GLOW_US) / GLOW_US)
    ctx.globalAlpha = (shown ? 0.4 : 0.22) + 0.35 * glow
    ctx.beginPath()
    points.forEach(({ x, y }, i) => (i ? ctx.lineTo(x, y) : ctx.moveTo(x, y)))
    ctx.fill()
  }

  const point = place => map.latLngToContainerPoint([place.lat, place.lon])
  ctx.globalAlpha = 0.8
  ctx.lineWidth = 1.5
  for (const { site, icao, kind } of lines) {
    const at = aircraft.get(icao)
    if (!at) continue
    const [from, to] = [point(at), point(site)]
    ctx.strokeStyle = site.colour
    ctx.setLineDash(kind === 'address' ? DASHES : NONE)
    ctx.beginPath()
    ctx.moveTo(from.x, from.y)
    ctx.lineTo(to.x, to.y)
    ctx.stroke()
  }
  ctx.globalAlpha = 1
  ctx.lineWidth = 2
  ctx.fillStyle = NEUTRAL
  for (const { icao, kind, colour } of marks) {
    const at = aircraft.get(icao)
    if (!at) continue
    const { x, y } = point(at)
    ctx.beginPath()
    if (kind === 'none') {
      ctx.arc(x, y + 13, 2.5, 0, 2 * Math.PI)
      ctx.fill()
      continue
    }
    ctx.strokeStyle = colour
    ctx.setLineDash(kind === 'address' ? DASHES : NONE)
    ctx.arc(x, y, 11, 0, 2 * Math.PI)
    ctx.stroke()
  }
  ctx.setLineDash(NONE)

  ctx.lineWidth = 2.5
  for (const [hit, age] of flashes) {
    const colour = colours.get(hit.drawId)
    const at = colour && aircraft.get(hit.icao)
    if (!at) continue
    const { x, y } = map.latLngToContainerPoint([at.lat, at.lon])
    const part = age / FLASH_US
    ctx.globalAlpha = 1 - part
    ctx.strokeStyle = colour
    ctx.beginPath()
    ctx.arc(x, y, 11 + 9 * part, 0, 2 * Math.PI)
    ctx.stroke()
  }
}

function radarDot({ id, lat, lon, colour }, label, setPointed, setPicked) {
  const name = document.createElement('span')
  name.textContent = label
  return L.circleMarker([lat, lon], { radius: 4, weight: 1, color: BG, fillColor: colour, fillOpacity: 1, bubblingMouseEvents: false })
    .bindTooltip(name, { direction: 'top' })
    .on('click', () => setPicked(old => (old === id ? null : id)))
    .on('tooltipopen', () => setPointed(id))
    .on('tooltipclose', () => setPointed(old => (old === id ? null : old)))
}

const NOT_LISTENING = {
  off: 'aircraft location is switched off in Settings.',
  no_radar_worker: 'the part that times the radars is not running.',
  starting: 'aircraft location is starting.',
  failed: 'aircraft location is not running.',
}

function Mark({ kind, colour }) {
  return <svg className={styles.mark} viewBox="0 0 12 12" aria-hidden="true">
    {kind === 'none' ? <circle cx="6" cy="6" r="2.5" fill={NEUTRAL} />
      : <circle cx="6" cy="6" r="4.8" fill="none" stroke={colour} strokeWidth="1.8" strokeDasharray={kind === 'address' ? '3 2.03' : undefined} />}
  </svg>
}

const count = (n, singular, plural) => `${n} ${n === 1 ? singular : plural}`

/**
 * The beam of every located radar, turning on a Leaflet map, and a ring on each aircraft as it
 * answers one. It draws on the map itself; what it returns is its part of the legend.
 * altFt: end the beams where the line of sight at this altitude does, not where they were heard to.
 * With altFt, only aircraft at or below it get a ring. A click on a radar shows only that one, and how
 * it stands with each aircraft: a full ring for one that answers its general calls, a dashed one for
 * one it asks by address, a grey dot for one in clear sight without a sign of either.
 * receiver: [lat, lon]; aircraft: those on the map; selectedIcao: show only the radars it answers.
 */
export default function MapBeams({ map, receiver, aircraft, selectedIcao, altFt }) {
  const { radars, failed, loadedAt } = useRadarTracks()
  const packet = useTimingEventStream({ df11Only: true, messageField: true })
  const sites = useMemo(() => beamSites(radars), [radars])
  const codes = useMemo(() => sitesByCode(sites), [sites])
  const [answers, setAnswers] = useState(NONE) // the radars in contact with the selected aircraft
  const [problem, setProblem] = useState(null)
  const [pointed, setPointed] = useState(null) // the radar whose name is shown
  const [chosen, setPicked] = useState(null) // the radar clicked
  const drawn = useMemo(() => sites.filter(site => site.drawId === site.id), [sites])
  // Changes when a radar is found or moves (0.001° is about 100 m), not each time the list is read.
  const places = (radars ?? []).filter(row => row.confirmed && row.place)
    .map(({ id, place }) => `${id} ${place.lat?.toFixed(3)} ${place.lon?.toFixed(3)}`).sort().join()
  const selected = selectedIcao ? aircraft.find(ac => ac.icao === selectedIcao) : null
  const horizons = useHorizons(sites.length ? sightAltitude(altFt, selected?.altitude) : null, places)
  const { ranges } = horizons
  const picked = drawn.find(site => site.id === chosen) ?? null
  const pickedId = picked?.id ?? null
  const numbers = sites.filter(site => site.drawId === pickedId).map(site => site.id).join()
  const heard = useContacts(numbers, pickedId != null || !!selectedIcao)
  const byAddress = useMemo(() => contactsByAddress(heard.contacts, sites), [heard.contacts, sites])
  // The highest aircraft to light up: with one selected, those up to its own altitude.
  const limitFt = altFt == null || horizons.off ? null : Number.isFinite(selected?.altitude) ? selected.altitude : altFt
  const scene = useRef({ sites: NONE, shown: null, hits: NONE, reach: new Map(), ranges: null, aircraft: new Map(), lit: {}, marks: NONE, lines: NONE })
  const feed = useRef({ packet: null, epoch: null, epochAt: 0 })

  useEffect(() => {
    scene.current.aircraft = new Map(aircraft.map(ac => [ac.icao.toUpperCase(), ac]))
  }, [aircraft])

  useEffect(() => { scene.current.sites = sites }, [sites])
  useEffect(() => { scene.current.ranges = ranges }, [ranges])
  useEffect(() => { scene.current.lit = { radarId: pickedId, limitFt } }, [pickedId, limitFt])

  // Each reply is matched once, as it arrives, with the beams as they are then.
  useEffect(() => {
    const state = scene.current
    if (packet && packet !== feed.current.packet) {
      if (packet.epoch !== feed.current.epoch) {
        // The receiver's clock started again: beams timed on the old one point anywhere.
        if (feed.current.epoch != null) feed.current.epochAt = Date.now()
        feed.current.epoch = packet.epoch
        state.hits = NONE
      }
      feed.current.packet = packet
      const place = receiver ? { lat: receiver[0], lon: receiver[1] } : null
      const events = (packet.events ?? NONE).map(normalizeTimingEvent)
      state.hits = addHits(state.hits, events, codes, place, packet.now_us)
      state.reach = growReach(state.reach, state.hits)
    }
    const list = packet ? aircraftContacts(selectedIcao, answeredBy(state.hits, selectedIcao, packet.now_us), byAddress) : NONE
    state.shown = pickedId != null ? new Set([pickedId]) : list.length ? new Set(list.map(radar => radar.drawId)) : null
    setAnswers(list)
  }, [packet, codes, receiver, selectedIcao, pickedId, byAddress])

  const status = useRef(null)
  status.current = () => {
    if (!receiver) return 'Set the receiver position to see beams.'
    if (!radars) return failed ? 'The radar list could not be read.' : 'Loading radars…'
    if (Date.now() - loadedAt > LIST_OLD_MS || loadedAt < feed.current.epochAt) return 'Waiting for new radar timing.'
    if (!sites.length) return 'No radar’s beam is known yet.'
    const { cursor } = feed.current.packet ?? {}
    if (!cursor) return 'Connecting…'
    return performance.now() - cursor.receivedAtMs > STALE_MS ? 'No new data from the receiver.' : null
  }

  useEffect(() => {
    if (!map) return
    const pane = map.getPane('beams') ?? map.createPane('beams')
    pane.style.zIndex = 350 // over the tiles, under trails and aircraft
    pane.style.pointerEvents = 'none'
    const canvas = L.DomUtil.create('canvas', '', pane)
    const still = matchMedia('(prefers-reduced-motion: reduce)')
    let zooming = false
    let frame
    let clock = null
    let shot = null
    const zoomStart = () => { zooming = true; canvas.style.visibility = 'hidden' }
    const zoomEnd = () => { zooming = false; canvas.style.visibility = '' }
    map.on('zoomstart', zoomStart).on('zoomend', zoomEnd)
    function paint(time) {
      frame = requestAnimationFrame(paint)
      const said = status.current()
      setProblem(said)
      const { packet: latest } = feed.current
      if (said || !latest) {
        canvas.getContext('2d').clearRect(0, 0, canvas.width, canvas.height)
        clock = null
        return
      }
      clock = advanceFieldClock(clock, { epoch: latest.epoch, nowUs: latest.now_us, receivedAtMs: latest.cursor.receivedAtMs }, time)
      if (zooming) return
      // With reduced motion the beams step with the packets; the map can still be moved between them.
      if (!still.matches || shot?.packet !== latest) shot = { packet: latest, timeUs: clock.renderNowUs }
      draw(canvas, map, scene.current, shot.timeUs)
    }
    frame = requestAnimationFrame(paint)
    return () => {
      cancelAnimationFrame(frame)
      map.off('zoomstart', zoomStart).off('zoomend', zoomEnd)
      canvas.remove()
    }
  }, [map])

  // The radars themselves, named when pointed at. A dot that has not changed is left alone, so that
  // its name stays while the list is read again.
  const dots = useRef(new Map())
  useEffect(() => {
    if (!map) return
    const old = dots.current
    const next = new Map(drawn.map(site => {
      const label = `${site.name} · turns in ${(site.beam.periodUs / 1e6).toFixed(1)} s`
      const key = `${site.id} ${site.lat} ${site.lon} ${label}`
      return [key, old.get(key) ?? radarDot(site, label, setPointed, setPicked).addTo(map)]
    }))
    for (const [key, dot] of old) if (!next.has(key)) dot.remove()
    dots.current = next
  }, [map, drawn])
  useEffect(() => () => {
    for (const dot of dots.current.values()) dot.remove()
    dots.current = new Map()
  }, [map])

  // A click beside the radars and aircraft shows all radars again.
  useEffect(() => {
    if (!map) return
    const clear = () => setPicked(null)
    map.on('click', clear)
    return () => { map.off('click', clear) }
  }, [map])

  // The last thing clicked counts: with a new aircraft selected, its radars are shown.
  useEffect(() => { setPicked(null) }, [selectedIcao])

  // All that the radar pointed at, or else the one clicked, has in sight.
  const outlined = pointed ?? pickedId
  useEffect(() => {
    const site = sites.find(({ id }) => id === outlined)
    if (!map || !site || !ranges?.[outlined]) return
    const outline = L.polygon(sightOutline(site, ranges[outlined]), { interactive: false, color: site.colour, weight: 1.5, fillOpacity: 0.12 }).addTo(map)
    return () => { outline.remove() }
  }, [map, sites, ranges, outlined])

  const nowUs = packet?.now_us ?? 0
  const marks = picked ? radarContacts({ drawId: picked.id, hits: scene.current.hits, byAddress,
    inSight: heard.radars === numbers ? heard.inSight : null, aircraft: scene.current.aircraft, limitFt, nowUs }) : NONE
  // By name, so that the list stays still as the answers come in.
  const listed = answers.map(({ drawId, us, kind }) => ({ site: sites.find(site => site.id === drawId), us, kind }))
    .filter(({ site }) => site).sort((a, b) => a.site.name.localeCompare(b.site.name))
  const altitude = horizons.altFt && `${horizons.altFt.toLocaleString()} ft`
  const others = selected && ranges ? inSight(sites, ranges, selected).filter(id => !answers.some(radar => radar.drawId === id)).length : null
  const ringed = limitFt == null ? 'aircraft answers' : `aircraft at or below ${limitFt.toLocaleString()} ft answers`
  useEffect(() => {
    scene.current.marks = picked ? marks.map(mark => ({ ...mark, colour: picked.colour })) : NONE
    scene.current.lines = !selectedIcao ? NONE : listed.filter(({ site }) => !picked || site.id === picked.id)
      .map(({ site, kind }) => ({ site, kind, icao: selectedIcao.toUpperCase() }))
  })
  const marked = kind => marks.filter(mark => mark.kind === kind).length
  const upTo = limitFt == null ? '' : ` at or below ${limitFt.toLocaleString()} ft`
  const { reason, windowS } = heard
  const own = picked && heard.radars === numbers // the answer is about the radar shown
  const listenedS = own ? heard.radarS : heard.listenedS
  const listening = !picked && !selectedIcao ? null
    : heard.failed ? 'Questions by address could not be read. Trying again.'
      : own && heard.listenedS && listenedS == null ? 'This radar’s beam is not being followed closely enough to find questions by address.'
        : reason ? `Questions by address cannot be found: ${NOT_LISTENING[reason] ?? NOT_LISTENING.failed}`
          : heard.contacts && !(listenedS >= windowS) ? `Listening for questions${own ? ' from this radar' : ''} by address: ${listenedS ?? 0} of ${windowS} s. More will appear.` : null
  const sight = horizons.off ? 'Terrain is switched off in Settings, so beams are as long as heard.'
    : horizons.error ? 'The lines of sight could not be read. Trying again.'
      : altFt != null && !ranges ? 'Loading lines of sight…'
        : horizons.left > horizons.waiting ? `Working out lines of sight: ${count(horizons.left, 'radar', 'radars')} left, drawn as long as heard.`
          : horizons.left ? `Waiting for elevation data for ${count(horizons.left, 'radar', 'radars')}, drawn as long as heard.` : null
  return (
    <span className={styles.legend}>
      {problem ? <span role="status">{problem}</span>
        : picked ? <span><span className={styles.radar}><i style={{ background: picked.colour }} /> {picked.name}</span>
          {' · Aircraft'}{upTo}: <Mark kind="calls" colour={picked.colour} /> {marked('calls')} answered its general calls
          {!reason && heard.contacts && <> · <Mark kind="address" colour={picked.colour} /> {marked('address')} asked by address</>}
          {own && heard.inSight?.length > 0 && <span title="Its answers may not have reached us, or the radar may not ask it. It does not mean unseen."> · <Mark kind="none" /> {marked('none')} in clear sight, no contact found</span>}
          {altitude && ranges?.[picked.id] && ` · Outline: line of sight at ${altitude} (rough, often too short when low)`} · Click the map for {answers.length ? 'all in contact with this aircraft' : 'all radars'}
        </span>
        : selectedIcao ? answers.length ? <>
          <span>Radars in contact with this aircraft:</span>
          {listed.map(({ site, us, kind }) => <span key={site.id} className={styles.radar}>
            <Mark kind={kind} colour={site.colour} /> {site.name}{' '}
            {kind === 'calls' ? <time>{Math.max(0, Math.round((nowUs - us) / 1e6))} s ago</time> : <span>by address</span>}
          </span>)}
        </> : <span>No contact with a located radar found for this aircraft. Radars may still see it.</span>
          : <span title="Aircraft that a radar has told to stop answering its general calls do not light up, though it still sees them. Click a radar or an aircraft to see those too. The length of a beam is not the radar’s range.">
            {drawn.length} radar beams{altitude && ` · End: line of sight at ${altitude} (rough, often too short when low)`} · Ring: {ringed} · No ring does not mean unseen
          </span>}
      {!problem && !picked && others != null && <span>{answers.length ? count(others, 'other located radar has', 'other located radars have') : count(others, 'located radar has', 'located radars have')} a clear line to it at {altitude} (rough, often too few when low). No contact does not mean unseen.</span>}
      {!problem && listening && <span role="status">{listening}</span>}
      {!problem && sight && <span role="status">{sight}</span>}
    </span>
  )
}
