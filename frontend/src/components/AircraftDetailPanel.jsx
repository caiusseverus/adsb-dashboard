import { useState, useEffect, useRef } from 'react'
import L from 'leaflet'
import 'leaflet/dist/leaflet.css'
import { closeMap } from '../utils/closeMap'
import { darkTiles } from '../utils/mapTiles'
import styles from './AircraftDetailPanel.module.css'
import { formatOperator } from '../utils/formatOperator'
import { direction, verticalSpeed } from '../utils/liveTraffic'
import { autopilotModes, emitterCategory, gpsAccuracy, rollAngle, selectedAltitude, turnRate } from '../utils/flightDetails'
import { emergencyLabel } from '../utils/category'
import { fmtAlt, fmtDateTime, fmtPeriod, fmtSpan } from '../utils/format'
import { formatSignalDbfs } from '../utils/signal'
import { SourceBadge, posSourceType } from './SourceBadge'
import { requestJson } from '../utils/serverError'
import { describeCategory, wakeName } from '../utils/typeCategory'
import { useResource } from '../utils/useResource'
import { RequestState } from './RequestState'
import Dialog from './Dialog'
import DataTable from './DataTable'
import { BG } from '../utils/theme'

const API_BASE = import.meta.env.PROD ? '' : 'http://localhost:8000'

function fetchJson(url, signal) {
  return fetch(url, { signal }).then(r => r.ok ? r.json() : Promise.reject(new Error(`HTTP ${r.status}`)))
}

function fmtAirport(icao, info) {
  if (!icao) return '?'
  const name = info?.Airport || info?.IATA
  return name ? `${icao} (${name})` : icao
}

function Field({ label, value, href }) {
  if (value == null || value === '') return null
  return (
    <div className={styles.field}>
      <span className={styles.fieldLabel}>{label}</span>
      {href
        ? <a className={styles.fieldValue} href={href} target="_blank" rel="noopener noreferrer">{value}</a>
        : <span className={styles.fieldValue}>{value}</span>
      }
    </div>
  )
}

// What the crew has set and how the aircraft moves. No heading while the aircraft sends none of it.
function FlightDetails({ live }) {
  const rows = [
    ['FMS altitude', live.nav_altitude_fms != null ? fmtAlt(selectedAltitude(live.nav_altitude_fms)) : null],
    ['Selected heading', live.nav_heading != null ? direction(live.nav_heading) : null],
    ['Pressure setting', live.nav_qnh != null ? `${Math.round(live.nav_qnh)} hPa` : null],
    ['Autopilot modes', autopilotModes(live.nav_modes)],
    ['Roll', rollAngle(live.roll)],
    ['Turn rate', turnRate(live.track_rate)],
    ['GPS altitude', live.alt_geom != null ? fmtAlt(live.alt_geom) : null],
    ['GPS accuracy', gpsAccuracy(live.nac_p)],
    ['ADS-B version', live.adsb_version],
  ].filter(([, value]) => value != null)
  if (!rows.length) return null
  return (
    <div style={{ marginTop: '0.5rem' }}>
      <h3 className={styles.sectionTitle} style={{ marginBottom: '0.3rem' }}>Flight details</h3>
      {rows.map(([label, value]) => <Field key={label} label={label} value={value} />)}
    </div>
  )
}

// Reconstruct lat/lon track from visit on a Leaflet mini-map
function MiniMap({ icao, visitId }) {
  const containerRef = useRef(null)
  const mapRef = useRef(null)
  const track = useResource(`${API_BASE}/api/aircraft/${icao}/visits/${visitId}/track`)
  const pts = track.data

  useEffect(() => {
    if (!containerRef.current) return

    // Init map once
    if (!mapRef.current) {
      mapRef.current = L.map(containerRef.current, {
        zoomControl: true,
        scrollWheelZoom: false,
      })
      L.tileLayer(darkTiles.url, {
        ...darkTiles.options,
        maxZoom: 18,
      }).addTo(mapRef.current)
      // Leaflet measures it before the opened row is laid out.
      mapRef.current.invalidateSize()
    }

    const map = mapRef.current
    // Clear previous layers
    map.eachLayer(l => { if (l instanceof L.Polyline || l instanceof L.CircleMarker) map.removeLayer(l) })

    if (!pts?.length) return
    const latlngs = pts.map(p => [p.lat, p.lon])
    L.polyline(latlngs, { color: '#388bfd', weight: 2, opacity: 0.8 }).addTo(map)
    // Open where it was first seen, filled where it was last seen, and named.
    const end = (at, name, fillColor, direction) => L.circleMarker(at, { radius: 5, color: '#388bfd', fillColor, fillOpacity: 1, weight: 2 })
      .bindTooltip(name, { permanent: true, direction, offset: [direction === 'left' ? -6 : 6, 0], className: styles.mapLabel }).addTo(map)
    const [first, last] = [latlngs[0], latlngs.at(-1)]
    const eastward = last[1] >= first[1]
    end(first, 'Start', BG, eastward ? 'left' : 'right')
    end(last, 'End', '#388bfd', eastward ? 'right' : 'left')
    // Re-measure again before fitting bounds in case the table row expansion
    // changed layout after the initial invalidateSize call above.
    map.invalidateSize()
    map.fitBounds(L.polyline(latlngs).getBounds(), { padding: [16, 16] })
    // The map is kept across visits: only what is drawn on it changes.
  }, [pts])

  // Destroy on unmount
  useEffect(() => {
    return () => {
      if (mapRef.current) {
        closeMap(mapRef.current)
        mapRef.current = null
      }
    }
  }, [])

  return <>
    <RequestState resource={track} name="the track" />
    {pts?.length === 0 && <p className={styles.noData}>No positions recorded for this visit.</p>}
    <div ref={containerRef} className={styles.miniMap} hidden={!pts?.length} />
  </>
}


const NONE = []
const VISITS_SHOWN = 50
const VISITS_MAX = 1000   // the most the server gives

const VISIT_COLUMNS = [
  { key: 'start', label: 'Time', value: v => v.start_ts, cell: v => fmtSpan(v.start_ts, v.end_ts) },
  { key: 'callsign', label: 'Callsign', value: v => v.callsign, cell: v => v.callsign || '—' },
  { key: 'route', label: 'Route', value: v => v.origin_icao, cell: v => v.origin_icao || v.dest_icao
    ? `${fmtAirport(v.origin_icao, v.origin_info)} → ${fmtAirport(v.dest_icao, v.dest_info)}` : '—' },
  { key: 'altitude', label: 'Highest', num: true, value: v => v.max_altitude, cell: v => fmtAlt(v.max_altitude) },
  { key: 'duration', label: 'Duration', num: true, value: v => v.end_ts - v.start_ts, cell: v => fmtPeriod(v.end_ts - v.start_ts) },
]

// Mount with key={icao}: every state below starts empty for a new aircraft, and leaving
// one cancels its requests so that a late reply cannot be shown for another.
export default function AircraftDetailPanel({ icao, snapshot, onClose, onRefreshed, initialVisitTs, onOpenCoverage, mode = 'modal', liveWarning = null }) {
  const details = useResource(`${API_BASE}/api/aircraft/${icao}`)
  const [visitLimit, setVisitLimit] = useState(VISITS_SHOWN)
  const visitList = useResource(`${API_BASE}/api/aircraft/${icao}/visits?limit=${visitLimit}`, { key: icao })
  const advisories = useResource(`${API_BASE}/api/acas/aircraft/${icao}?limit=10`)
  const watch = useResource(`${API_BASE}/api/notify/watchlist/${icao}`)
  const [refreshed, setRefreshed] = useState(null)   // the answer to the last refresh
  const [refreshing, setRefreshing] = useState(false)
  const [toggled, setToggled] = useState(null)       // the watch state after a change made here
  const [watchBusy, setWatchBusy] = useState(false)
  const [failure, setFailure] = useState(null)
  const [activeVisitId, setActiveVisitId] = useState(null)
  const [visitTs, setVisitTs] = useState(initialVisitTs)
  if (visitTs !== initialVisitTs) {   // Back or Forward to another visit of this aircraft
    setVisitTs(initialVisitTs)
    setActiveVisitId(null)
  }
  const [photo, setPhoto] = useState(null)
  const [route, setRoute] = useState(null)

  const data = refreshed ?? details.data
  const visits = visitList.data?.items ?? NONE
  const visitTotal = visitList.data?.total ?? 0
  const showMoreVisits = () => setVisitLimit(n => Math.min(VISITS_MAX, n * 3))
  const acasEvents = advisories.data ?? NONE
  // Unknown until read. Adding an aircraft already listed would erase its label and range.
  const watched = toggled ?? watch.data?.watched

  const refresh = async () => {
    setRefreshing(true); setFailure(null)
    try {
      setRefreshed(await requestJson(`${API_BASE}/api/aircraft/${icao}/refresh`, 'POST'))
      onRefreshed?.()
    } catch (e) {
      setFailure(`Aircraft details not refreshed: ${e.message}`)
    } finally {
      setRefreshing(false)
    }
  }

  useEffect(() => {
    const controller = new AbortController()
    const { signal } = controller
    fetchJson(`https://api.planespotters.net/pub/photos/hex/${icao}`, signal)
      .then(d => {
        const p = d?.photos?.[0]
        if (p) setPhoto({ src: p.thumbnail_large?.src || p.thumbnail?.src, link: p.link, photographer: p.photographer })
      })
      .catch(() => {})
    return () => controller.abort()
  }, [icao])

  // Fetch route (airport names) — requires a callsign; prefer live callsign, fall back to visit
  const liveCallsign = snapshot?.aircraft?.find(a => a.icao === icao)?.callsign
  useEffect(() => {
    setRoute(null)
    const callsign = liveCallsign || visits[0]?.callsign
    if (!callsign) return
    const controller = new AbortController()
    fetchJson(`${API_BASE}/api/aircraft/${icao}/route?callsign=${encodeURIComponent(callsign)}`, controller.signal)
      .then(d => { if (d?.origin?.icao || d?.destination?.icao) setRoute(d) })
      .catch(() => {})
    return () => controller.abort()
  }, [icao, liveCallsign, visits])

  const toggleWatch = async () => {
    setWatchBusy(true); setFailure(null)
    try {
      await requestJson(`${API_BASE}/api/notify/watchlist/${icao}`, watched ? 'DELETE' : 'POST',
        watched ? undefined : { max_range_nm: null })
      setToggled(!watched)
    } catch (e) {
      setFailure(`Watchlist not changed: ${e.message}`)
    } finally {
      setWatchBusy(false)
    }
  }

  // Beside the map, Escape closes it too. As a dialog, the browser sees to that.
  useEffect(() => {
    if (mode !== 'drawer') return
    function onKey(e) { if (e.key === 'Escape' && !document.querySelector('dialog[open]')) onClose() }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [mode, onClose])

  // What was read with the details is of that moment: it serves only until the first live update,
  // and an aircraft not in the update has gone.
  const liveData = snapshot?.aircraft ? snapshot.aircraft.find(a => a.icao === icao) : data?.live

  const regStr = data?.registration || ''
  const typeStr = data?.type_code
    ? [data.type_code, data.type_full_name].filter(Boolean).join(' · ')
    : data?.type_desc || ''
  const opStr = formatOperator(data?.operator) || ''

  // Auto-select the visit that contains the given timestamp (e.g. from an events page link)
  useEffect(() => {
    if (!initialVisitTs || !visits.length || activeVisitId) return
    const match = visits.find(v => v.start_ts <= initialVisitTs && initialVisitTs <= v.end_ts)
    if (match) setActiveVisitId(match.id)
    // An event of long ago is in a visit further down the list.
    else if (visits.at(-1).start_ts > initialVisitTs && visits.length < Math.min(visitTotal, VISITS_MAX)) showMoreVisits()
  }, [visits, initialVisitTs]) // eslint-disable-line react-hooks/exhaustive-deps

  const panel = <>

        {/* Header */}
        <div className={styles.header}>
          <h2 className={styles.headerIcao}>{icao}</h2>
          {data?.military && <span className={styles.milBadge}>MIL</span>}
          {regStr && <><span className={styles.headerSep}>·</span><span className={styles.headerReg}>{regStr}</span></>}
          {typeStr && <><span className={styles.headerSep}>·</span><span className={styles.headerType}>{typeStr}</span></>}
          {opStr && <><span className={styles.headerSep}>·</span><span className={styles.headerOperator}>{opStr}</span></>}
          <div className={styles.headerActions}>
            <button
              type="button" aria-pressed={!!watched}
              onClick={toggleWatch} disabled={watched === undefined || watchBusy}
            >{watched ? '★ Watching' : '☆ Watch'}</button>
            {onOpenCoverage && (
              <button onClick={() => onOpenCoverage(icao)}>
                Coverage
              </button>
            )}
            <button onClick={refresh} disabled={refreshing} title="Look up details again" aria-label="Look up details again">
              {refreshing ? '…' : '↻'}
            </button>
            <button className={styles.closeBtn} onClick={onClose} aria-label="Close">×</button>
          </div>
        </div>

        {failure && <div className={styles.failure} role="alert">{failure}</div>}
        {watch.error && watched === undefined && <RequestState resource={watch} name="the watchlist" />}
        {!data && <RequestState resource={details} name="the aircraft" />}

        {data && (
          <div className={styles.body}>

            {/* Photo */}
            {photo?.src && (
              <>
                <a href={photo.link} target="_blank" rel="noopener noreferrer">
                  <img src={photo.src} alt={`Aircraft ${icao}`} className={styles.photo} />
                </a>
                {photo.photographer && (
                  <div className={styles.photoCredit}>Photo: {photo.photographer}</div>
                )}
              </>
            )}

            {/* Two-column: Airframe | Live */}
            <div className={styles.twoCol}>
              {/* Left: airframe details */}
              <div className={styles.col}>
                <h3 className={styles.sectionTitle}>Aircraft</h3>
                <Field label="Country"     value={data.country} />
                <Field label="Class"    value={describeCategory(data.type_category)} />
                <Field label="Wake category"         value={wakeName(data.wtc)} />
                <Field label="Reported category" value={emitterCategory(liveData?.emitter_category)} />
                <Field label="Model"     value={data.type_code ? data.type_desc : null} />
                <Field label="Year"        value={data.year} />
                {data.history && (
                  <>
                    <Field label="First seen"
                      value={fmtDateTime(data.history.first_seen)} />
                  </>
                )}
                {data.history && (
                  <div className={styles.flagsRow}>
                    {data.history.rare         && <span className={`${styles.flag} ${styles.flagRare}`}>Rare type</span>}
                    {data.history.sighting_count === 1 && <span className={`${styles.flag} ${styles.flagNew}`}>First visit</span>}
                    {data.history.interesting  && <span className={`${styles.flag} ${styles.flagInt}`}>Interesting</span>}
                    {data.history.foreign_military && <span className={`${styles.flag} ${styles.flagMil}`}>Foreign military</span>}
                  </div>
                )}
              </div>

              {/* Right: live state (if active) */}
              <div className={styles.col}>
                <h3 className={styles.sectionTitle} style={{ display: 'flex', alignItems: 'center', gap: '0.4rem' }}>
                  Now
                  {liveData && <SourceBadge type={posSourceType(liveData)} />}
                  {liveData && liveWarning && <span className={styles.liveWarning}>{liveWarning}</span>}
                </h3>
                {liveData ? (
                  <>
                    <Field label="Callsign"   value={liveData.callsign} />
                    <Field label="Altitude"   value={liveData.altitude != null ? fmtAlt(liveData.altitude) : null} />
                    <Field label="Selected altitude"   value={liveData.selected_alt != null ? fmtAlt(selectedAltitude(liveData.selected_alt)) : null} />
                    <Field label="Ground speed" value={liveData.gs != null ? `${Math.round(liveData.gs)} kt` : null} />
                    <Field label="Track"      value={liveData.track != null ? direction(liveData.track) : null} />
                    <Field label="Airspeed"      value={
                      liveData.airspeed_kts != null
                        ? `${liveData.airspeed_kts} kt${liveData.airspeed_type ? ` (${liveData.airspeed_type})` : ''}`
                        : null
                    } />
                    {liveData.mach != null && (
                      <Field label="Mach" value={`M${liveData.mach.toFixed(3)}`} />
                    )}
                    <Field label="Heading"    value={liveData.heading_deg != null ? `${liveData.heading_deg}°` : null} />
                    <Field label="Vertical speed" value={
                      liveData.vertical_rate_fpm != null ? verticalSpeed(liveData.vertical_rate_fpm) : null
                    } />
                    <Field label="Range"      value={liveData.range_nm != null ? `${liveData.range_nm} nm` : null} />
                    <Field label="Bearing"    value={liveData.bearing_deg != null ? direction(liveData.bearing_deg) : null} />
                    {liveData.lat != null && liveData.lon != null && (
                      <Field
                        label="Position"
                        value={`${liveData.lat.toFixed(4)}, ${liveData.lon.toFixed(4)}`}
                        href={`https://www.openstreetmap.org/?mlat=${liveData.lat}&mlon=${liveData.lon}&zoom=10`}
                      />
                    )}
                    <Field label="Squawk"     value={[liveData.squawk, emergencyLabel(liveData)].filter(Boolean).join(' · ')} />
                    <Field label="Signal"     value={formatSignalDbfs(liveData.signal)} />
                    <Field label="Messages"   value={liveData.msg_count?.toLocaleString()} />
                    <Field label="Last seen"  value={liveData.age != null ? `${liveData.age} s ago` : null} />

                    <FlightDetails live={liveData} />

                    {/* Route from most-recent visit or live hexdb lookup */}
                    {route && (
                      <div style={{ marginTop: '0.5rem' }}>
                        <h3 className={styles.sectionTitle} style={{ marginBottom: '0.3rem' }}>Route</h3>
                        <div className={styles.routeInline}>
                          <span className={styles.routeCode}>
                            {route.origin.icao}
                            {route.origin.info?.Airport && (
                              <span className={styles.routeAirportName}> ({route.origin.info.Airport || route.origin.info.IATA})</span>
                            )}
                          </span>
                          <span className={styles.routeArrow}>→</span>
                          <span className={styles.routeCode}>
                            {route.destination.icao}
                            {route.destination.info?.Airport && (
                              <span className={styles.routeAirportName}> ({route.destination.info.Airport || route.destination.info.IATA})</span>
                            )}
                          </span>
                        </div>
                      </div>
                    )}
                  </>
                ) : (
                  <div className={styles.noData} style={{ paddingTop: '0.5rem' }}>Not in range</div>
                )}
              </div>
            </div>

            {/* Visits table */}
            <RequestState resource={visitList} name="visits" />
            {visitTotal === 0 && visitList.data && <p className={styles.noData}>No visits recorded.</p>}
            {visits.length > 0 && (
              <div className={styles.visitsSection}>
                <h3 className={styles.sectionTitle}>Visits ({visitTotal.toLocaleString()})</h3>
                <DataTable label="Visits" columns={VISIT_COLUMNS} rows={visits} rowKey={visit => visit.id}
                  open={activeVisitId} onOpen={setActiveVisitId}
                  detail={visit => <MiniMap icao={icao} visitId={visit.id} />} />
                {visits.length < Math.min(visitTotal, VISITS_MAX) && <div className={styles.more}>
                  <span>Latest {visits.length} of {visitTotal.toLocaleString()}</span>
                  <button disabled={visits.length < visitLimit} onClick={showMoreVisits}>Show more</button>
                </div>}
              </div>
            )}

            {/* ACAS events */}
            {advisories.error && <RequestState resource={advisories} name="ACAS advisories" />}
            {acasEvents.length > 0 && (
              <div className={styles.acasSection}>
                <h3 className={styles.sectionTitle}>ACAS advisories</h3>
                {acasEvents.map(ev => (
                  <div key={ev.ts + ev.icao} className={styles.acasEvent}>
                    <span className={styles.acasEvTime}>{fmtDateTime(ev.ts)}</span>
                    <span className={ev.ra_corrective ? styles.correctiveBadge : styles.preventiveBadge}>
                      {ev.ra_description}
                    </span>
                    {ev.threat_icao && (
                      <span className={styles.acasThreat}>
                        with {ev.threat_reg || ev.threat_icao}
                        {ev.threat_type_code && ` (${ev.threat_type_code})`}
                      </span>
                    )}
                    {ev.altitude != null && (
                      <span className={styles.acasAlt}>{ev.altitude.toLocaleString()} ft</span>
                    )}
                    {ev.mte ? <span className={styles.mteBadge}>Several aircraft</span> : null}
                  </div>
                ))}
              </div>
            )}

          </div>
        )}

  </>

  return mode === 'drawer'
    ? <aside className={styles.drawer} aria-label={`Aircraft ${icao}`}>{panel}</aside>
    : <Dialog label={`Aircraft ${icao}`} className={styles.modal} onClose={onClose}>{panel}</Dialog>
}
