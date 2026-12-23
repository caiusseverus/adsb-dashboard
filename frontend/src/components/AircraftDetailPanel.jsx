import { Fragment, useState, useEffect, useRef } from 'react'
import L from 'leaflet'
import 'leaflet/dist/leaflet.css'
import { darkTiles } from '../utils/mapTiles'
import styles from './AircraftDetailPanel.module.css'
import { formatOperator } from '../utils/formatOperator'
import { EMERGENCY_SQUAWKS } from '../utils/squawks'
import { fmtAlt } from '../utils/format'
import { formatSignalDbfs } from '../utils/signal'
import { SourceBadge, posSourceType } from './SourceBadge'
import { requestJson } from '../utils/serverError'
import { useResource } from '../utils/useResource'
import { RequestState } from './RequestState'

const API_BASE = import.meta.env.PROD ? '' : 'http://localhost:8000'

function fetchJson(url, signal) {
  return fetch(url, { signal }).then(r => r.ok ? r.json() : Promise.reject(new Error(`HTTP ${r.status}`)))
}

function fmtDateTime(unix) {
  if (!unix) return '—'
  const d = new Date(unix * 1000)
  return d.toLocaleDateString(undefined, { day: '2-digit', month: 'short' })
    + ' ' + d.toLocaleTimeString(undefined, { hour: '2-digit', minute: '2-digit', hour12: false })
}

function fmtTime(unix) {
  if (!unix) return '—'
  return new Date(unix * 1000).toLocaleTimeString(undefined, { hour: '2-digit', minute: '2-digit', hour12: false })
}

// Same calendar day in local time?
function sameDay(startTs, endTs) {
  if (!startTs || !endTs) return false
  const a = new Date(startTs * 1000), b = new Date(endTs * 1000)
  return a.getFullYear() === b.getFullYear() && a.getMonth() === b.getMonth() && a.getDate() === b.getDate()
}


function fmtAirport(icao, info) {
  if (!icao) return '?'
  const name = info?.Airport || info?.IATA
  return name ? `${icao} (${name})` : icao
}

function fmtDuration(startTs, endTs) {
  if (!startTs || !endTs) return null
  const secs = endTs - startTs
  if (secs < 60) return `${secs}s`
  const mins = Math.floor(secs / 60)
  if (mins < 60) return `${mins}m`
  return `${Math.floor(mins / 60)}h ${mins % 60}m`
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
      // The container is inside a conditionally-rendered table row; Leaflet measures
      // it before layout is fully settled. invalidateSize() forces a re-measure.
      mapRef.current.invalidateSize()
    }

    const map = mapRef.current
    // Clear previous layers
    map.eachLayer(l => { if (l instanceof L.Polyline || l instanceof L.CircleMarker) map.removeLayer(l) })

    if (!pts?.length) return
    const latlngs = pts.map(p => [p.lat, p.lon])
    L.polyline(latlngs, { color: '#388bfd', weight: 2, opacity: 0.8 }).addTo(map)
    // Start/end markers
    L.circleMarker(latlngs[0], { radius: 5, color: '#3fb950', fillColor: '#3fb950', fillOpacity: 1, weight: 0 }).addTo(map)
    L.circleMarker(latlngs[latlngs.length - 1], { radius: 5, color: '#f85149', fillColor: '#f85149', fillOpacity: 1, weight: 0 }).addTo(map)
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
        mapRef.current.remove()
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

// Mount with key={icao}: every state below starts empty for a new aircraft, and leaving
// one cancels its requests so that a late reply cannot be shown for another.
export default function AircraftDetailPanel({ icao, snapshot, onClose, onRefreshed, initialVisitTs, onOpenCoverage, mode = 'modal', liveWarning = null }) {
  const details = useResource(`${API_BASE}/api/aircraft/${icao}`)
  const visitList = useResource(`${API_BASE}/api/aircraft/${icao}/visits`)
  const advisories = useResource(`${API_BASE}/api/acas/aircraft/${icao}?limit=10`)
  const watch = useResource(`${API_BASE}/api/notify/watchlist/${icao}`)
  const [refreshed, setRefreshed] = useState(null)   // the answer to the last refresh
  const [refreshing, setRefreshing] = useState(false)
  const [toggled, setToggled] = useState(null)       // the watch state after a change made here
  const [watchBusy, setWatchBusy] = useState(false)
  const [failure, setFailure] = useState(null)
  const [activeVisitId, setActiveVisitId] = useState(null)
  const [photo, setPhoto] = useState(null)
  const [route, setRoute] = useState(null)

  const data = refreshed ?? details.data
  const visits = visitList.data ?? NONE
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

  // Close on Escape or backdrop click
  useEffect(() => {
    function onKey(e) { if (e.key === 'Escape') onClose() }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [onClose])

  // Live data: prefer real-time snapshot
  const liveData = snapshot?.aircraft?.find(a => a.icao === icao) ?? data?.live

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
  }, [visits, initialVisitTs]) // eslint-disable-line react-hooks/exhaustive-deps

  const handleVisitRowClick = (visitId) => {
    setActiveVisitId(prev => prev === visitId ? null : visitId)
  }

  const panelClass = mode === 'drawer' ? styles.drawer : styles.modal

  const panel = (
    <div className={panelClass}>

        {/* Header */}
        <div className={styles.header}>
          <span className={styles.headerIcao}>{icao}</span>
          {data?.military && <span className={styles.milBadge}>MIL</span>}
          {regStr && <><span className={styles.headerSep}>·</span><span className={styles.headerReg}>{regStr}</span></>}
          {typeStr && <><span className={styles.headerSep}>·</span><span className={styles.headerType}>{typeStr}</span></>}
          {opStr && <><span className={styles.headerSep}>·</span><span className={styles.headerOperator}>{opStr}</span></>}
          <div className={styles.headerActions}>
            <button
              className={`${styles.watchBtn}${watched ? ' ' + styles.watching : ''}`}
              onClick={toggleWatch} disabled={watched === undefined || watchBusy}
            >{watched ? '★ Watching' : '☆ Watch'}</button>
            {onOpenCoverage && (
              <button className={styles.iconBtn} onClick={() => onOpenCoverage(icao)} title="View on 3D coverage map">
                3D
              </button>
            )}
            <button className={styles.iconBtn} onClick={refresh} disabled={refreshing} title="Re-apply enrichment">
              {refreshing ? '…' : '↻'}
            </button>
            <button className={styles.closeBtn} onClick={onClose} aria-label="Close">✕</button>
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
                <div className={styles.sectionTitle}>Airframe</div>
                <Field label="ICAO"        value={icao} />
                <Field label="Registration" value={data.registration} />
                <Field label="Operator"    value={opStr} />
                <Field label="Country"     value={data.country} />
                <Field label="Type code"   value={data.type_code} />
                <Field label="Full name"   value={data.type_full_name} />
                <Field label="Category"    value={data.type_category} />
                <Field label="WTC"         value={data.wtc} />
                <Field label="Details"     value={data.type_desc} />
                <Field label="Year"        value={data.year} />
                {data.history && (
                  <>
                    <Field label="First seen"
                      value={fmtDateTime(data.history.first_seen)} />
                    <Field label="Sessions"
                      value={data.history.sighting_count} />
                  </>
                )}
                {data.history && (
                  <div className={styles.flagsRow}>
                    {data.military             && <span className={`${styles.flag} ${styles.flagMil}`}>Military</span>}
                    {data.history.rare         && <span className={`${styles.flag} ${styles.flagRare}`}>Rare type</span>}
                    {data.history.sighting_count === 1 && <span className={`${styles.flag} ${styles.flagNew}`}>Seen once</span>}
                    {data.history.interesting  && <span className={`${styles.flag} ${styles.flagInt}`}>Interesting</span>}
                    {data.history.foreign_military && <span className={`${styles.flag} ${styles.flagMil}`}>Foreign mil</span>}
                  </div>
                )}
              </div>

              {/* Right: live state (if active) */}
              <div className={styles.col}>
                <div className={styles.sectionTitle} style={{ display: 'flex', alignItems: 'center', gap: '0.4rem' }}>
                  Now
                  {liveData && <SourceBadge type={posSourceType(liveData)} />}
                  {liveData && liveWarning && <span className={styles.liveWarning}>{liveWarning}</span>}
                  {!liveData && <span style={{ color: 'var(--text-muted)', fontWeight: 400 }}>· not in range</span>}
                </div>
                {liveData ? (
                  <>
                    <Field label="Callsign"   value={liveData.callsign} />
                    <Field label="Altitude"   value={fmtAlt(liveData.altitude)} />
                    <Field label="Sel. alt"   value={fmtAlt(liveData.selected_alt)} />
                    <Field label="Speed"      value={
                      liveData.airspeed_kts != null
                        ? `${liveData.airspeed_kts} kt${liveData.airspeed_type ? ` (${liveData.airspeed_type})` : ''}`
                        : null
                    } />
                    {liveData.mach != null && (
                      <Field label="Mach" value={`M${liveData.mach.toFixed(3)}`} />
                    )}
                    <Field label="Heading"    value={liveData.heading_deg != null ? `${liveData.heading_deg}°` : null} />
                    <Field label="Vert. rate" value={
                      liveData.vertical_rate_fpm != null
                        ? `${liveData.vertical_rate_fpm > 0 ? '+' : ''}${liveData.vertical_rate_fpm} fpm`
                        : null
                    } />
                    <Field label="Range"      value={liveData.range_nm != null ? `${liveData.range_nm} nm` : null} />
                    {liveData.lat != null && liveData.lon != null && (
                      <Field
                        label="Position"
                        value={`${liveData.lat.toFixed(4)}, ${liveData.lon.toFixed(4)}`}
                        href={`https://www.openstreetmap.org/?mlat=${liveData.lat}&mlon=${liveData.lon}&zoom=10`}
                      />
                    )}
                    <Field label="Squawk"     value={
                      liveData.squawk
                        ? `${liveData.squawk}${EMERGENCY_SQUAWKS[liveData.squawk] ? ` — ${EMERGENCY_SQUAWKS[liveData.squawk]}` : ''}`
                        : null
                    } />
                    <Field label="Signal"     value={formatSignalDbfs(liveData.signal)} />
                    <Field label="Messages"   value={liveData.msg_count} />
                    <Field label="Last seen"  value={liveData.age != null ? `${liveData.age}s ago` : null} />

                    {/* Route from most-recent visit or live hexdb lookup */}
                    {route && (
                      <div style={{ marginTop: '0.5rem' }}>
                        <div className={styles.sectionTitle} style={{ marginBottom: '0.3rem' }}>Route</div>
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
                  <div className={styles.noData} style={{ paddingTop: '0.5rem' }}>No live data</div>
                )}
              </div>
            </div>

            {/* Visits table */}
            <RequestState resource={visitList} name="visits" />
            {visitList.data?.length === 0 && <p className={styles.noData}>No visits recorded.</p>}
            {visits.length > 0 && (
              <div className={styles.visitsSection}>
                <div className={styles.sectionTitle}>Visit History ({visits.length})</div>
                <table className={styles.visitsTable}>
                  <thead>
                    <tr>
                      <th>Start</th>
                      <th>End</th>
                      <th>Callsign</th>
                      <th>Route</th>
                      <th>Max alt</th>
                      <th style={{ textAlign: 'right' }}>Duration</th>
                    </tr>
                  </thead>
                  <tbody>
                    {visits.map(v => (
                      <Fragment key={v.id}>
                        <tr
                          className={`${styles.visitRow}${activeVisitId === v.id ? ' ' + styles.active : ''}`}
                          onClick={() => handleVisitRowClick(v.id)}
                          title="Click to show track"
                        >
                          <td className={styles.visitTime}>{fmtDateTime(v.start_ts)}</td>
                          <td className={styles.visitTime}>{sameDay(v.start_ts, v.end_ts) ? fmtTime(v.end_ts) : fmtDateTime(v.end_ts)}</td>
                          <td><span className={styles.visitCallsign}>{v.callsign || '—'}</span></td>
                          <td>
                            {(v.origin_icao || v.dest_icao)
                              ? <span className={styles.visitRoute}>
                                  {fmtAirport(v.origin_icao, v.origin_info)}
                                  {' → '}
                                  {fmtAirport(v.dest_icao, v.dest_info)}
                                </span>
                              : <span className={styles.noData}>—</span>
                            }
                          </td>
                          <td className={styles.visitAlt}>{v.max_altitude ? (v.max_altitude.toLocaleString() + ' ft') : '—'}</td>
                          <td className={styles.visitDur}>{fmtDuration(v.start_ts, v.end_ts) ?? '—'}</td>
                        </tr>
                        {activeVisitId === v.id && (
                          <tr>
                            <td colSpan={6} style={{ padding: '0 0.5rem 0.5rem' }}>
                              <MiniMap icao={icao} visitId={v.id} />
                            </td>
                          </tr>
                        )}
                      </Fragment>
                    ))}
                  </tbody>
                </table>
              </div>
            )}

            {/* ACAS events */}
            {advisories.error && <RequestState resource={advisories} name="ACAS events" />}
            {acasEvents.length > 0 && (
              <div className={styles.acasSection}>
                <div className={styles.sectionTitle}>ACAS Events</div>
                {acasEvents.map(ev => (
                  <div key={ev.ts + ev.icao} className={styles.acasEvent}>
                    <span className={styles.acasEvTime}>{new Date(ev.ts * 1000).toLocaleString()}</span>
                    <span className={ev.ra_corrective ? styles.correctiveBadge : styles.preventiveBadge}>
                      {ev.ra_description}
                    </span>
                    {ev.threat_icao && (
                      <span className={styles.acasThreat}>
                        vs {ev.threat_reg || ev.threat_icao}
                        {ev.threat_type_code && ` (${ev.threat_type_code})`}
                      </span>
                    )}
                    {ev.altitude != null && (
                      <span className={styles.acasAlt}>{ev.altitude.toLocaleString()} ft</span>
                    )}
                    {ev.mte ? <span className={styles.mteBadge}>MTE</span> : null}
                  </div>
                ))}
              </div>
            )}

          </div>
        )}

      </div>
  )

  if (mode === 'drawer') return panel

  return (
    <div className={styles.overlay} onMouseDown={e => { if (e.target === e.currentTarget) onClose() }}>
      {panel}
    </div>
  )
}
