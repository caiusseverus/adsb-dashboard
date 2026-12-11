import { useCallback, useEffect, useRef, useState } from 'react'
import L from 'leaflet'
import 'leaflet/dist/leaflet.css'
import { darkTiles } from '../utils/mapTiles'
import { countRadars, describePin, formatAgo, formatKm, radarLabel } from '../utils/radarList'
import pageStyles from '../pages/RadarPage.module.css'
import styles from './RadarListPanel.module.css'

const API_BASE = import.meta.env.PROD ? '' : 'http://localhost:8000'
const POLL_MS = 60_000
const RADAR_COLOUR = '#bc8cff'
const SELECTED_COLOUR = '#f0883e'
const PIN_COLOURS = { good: '#3fb950', warn: '#d29922', none: '#8b949e' }

function useRadars() {
  const [state, setState] = useState({ radars: null, failed: false })
  useEffect(() => {
    const controller = new AbortController()
    async function load() {
      try {
        const response = await fetch(`${API_BASE}/api/radar/tracks`, { signal: controller.signal })
        if (!response.ok) throw new Error(`HTTP ${response.status}`)
        const { tracks } = await response.json()
        setState({ radars: tracks, failed: false })
      } catch {
        if (!controller.signal.aborted) setState(previous => ({ ...previous, failed: true }))
      }
    }
    load()
    const id = setInterval(load, POLL_MS)
    return () => {
      controller.abort()
      clearInterval(id)
    }
  }, [])
  return state
}

function RadarMap({ radars, selectedIid, focus, onSelect }) {
  const mapRef = useRef(null)
  const layerRef = useRef(null)
  const fittedRef = useRef(false)

  const mapDivRef = useCallback(node => {
    if (node) {
      const map = L.map(node, { center: [51, 2], zoom: 5 })
      L.tileLayer(darkTiles.url, darkTiles.options).addTo(map)
      layerRef.current = L.layerGroup().addTo(map)
      mapRef.current = map
    } else {
      mapRef.current?.remove()
      mapRef.current = null
      fittedRef.current = false
    }
  }, [])

  useEffect(() => {
    layerRef.current.clearLayers()
    for (const radar of radars) {
      const selected = radar.iid === selectedIid
      const colour = selected ? SELECTED_COLOUR : RADAR_COLOUR
      L.circleMarker([radar.lat, radar.lon], {
        radius: selected ? 8 : 6, color: colour, weight: 2, fillColor: colour, fillOpacity: 0.35,
      })
        .bindTooltip(radarLabel(radar), {
          permanent: true, direction: 'right', offset: [6, 0],
          className: selected ? `${styles.label} ${styles.labelSelected}` : styles.label,
        })
        .on('click', () => onSelect(radar))
        .addTo(layerRef.current)
    }
    if (!fittedRef.current && radars.length > 0) {
      mapRef.current.fitBounds(radars.map(radar => [radar.lat, radar.lon]), { padding: [30, 30], maxZoom: 9 })
      fittedRef.current = true
    }
  }, [radars, selectedIid, onSelect])

  useEffect(() => {
    if (focus) mapRef.current.setView([focus.lat, focus.lon], Math.max(mapRef.current.getZoom(), 8))
  }, [focus])

  return <div ref={mapDivRef} className={styles.map} role="region" aria-label="Map of confirmed radars" />
}

export default function RadarListPanel({ selectedIid, activeIids, onSelectIid }) {
  const { radars, failed } = useRadars()
  const [focus, setFocus] = useState(null)
  const now = Date.now() / 1000

  const selectOnMap = useCallback(radar => {
    if (activeIids.has(radar.iid)) onSelectIid(radar.iid)
  }, [activeIids, onSelectIid])

  const selectInList = radar => {
    setFocus({ lat: radar.lat, lon: radar.lon })
    selectOnMap(radar)
  }

  return (
    <section className={pageStyles.card} data-panel="radar-list">
      <div className={pageStyles.cardHeader}>
        <div>
          <div className={pageStyles.cardTitle}>Radars</div>
          <div className={pageStyles.sectionLead}>
            Every radar found, including several sharing one code. Places come from the site fit, not the live solver.
          </div>
        </div>
        {radars && <span className={pageStyles.cardSub}>{countRadars(radars)}</span>}
      </div>
      {failed && <div className={styles.error} role="status">The list of radars could not be loaded. Trying again every minute.</div>}
      {radars == null ? (
        !failed && <div className={pageStyles.empty}>Loading…</div>
      ) : radars.length === 0 ? (
        <div className={pageStyles.empty}>No radars yet. The first usually appear within an hour or two, if the site fit is switched on.</div>
      ) : (
        <>
          <RadarMap radars={radars.filter(radar => radar.confirmed)} selectedIid={selectedIid} focus={focus} onSelect={selectOnMap} />
          <div className={pageStyles.tableWrap}>
            <table className={pageStyles.table}>
              <thead>
                <tr>
                  <th title="Code, then the radar's own number on that code">Radar</th>
                  <th>State</th>
                  <th>Period</th>
                  <th>Place</th>
                  <th title="Half of the recent fits lie within this distance of the place shown">Spread</th>
                  <th>Fits</th>
                  <th>Last heard</th>
                  <th>Pin</th>
                  <th title="Other codes with a radar of the same period and place">Also on code</th>
                </tr>
              </thead>
              <tbody>
                {radars.map(radar => {
                  const pin = describePin(radar)
                  const stateColour = radar.confirmed ? '#3fb950' : '#8b949e'
                  return (
                    <tr
                      key={`${radar.iid}:${radar.first_seen}`}
                      className={radar.iid === selectedIid ? pageStyles.rowSelected : pageStyles.row}
                      onClick={() => selectInList(radar)}
                    >
                      <td className={pageStyles.monoCell}>{radarLabel(radar)}</td>
                      <td>
                        <span
                          className={pageStyles.statusBadge}
                          style={{ background: `${stateColour}22`, color: stateColour, borderColor: `${stateColour}55` }}
                        >
                          {radar.confirmed ? 'Confirmed' : 'Tentative'}
                        </span>
                      </td>
                      <td className={pageStyles.monoCell}>{radar.period_s.toFixed(3)}s</td>
                      <td className={pageStyles.monoCell}>
                        <a
                          className={styles.place}
                          href={`https://www.google.com/maps?q=${radar.lat},${radar.lon}&t=k`}
                          target="_blank"
                          rel="noopener noreferrer"
                          title="Open in Google Maps satellite view"
                          onClick={event => event.stopPropagation()}
                        >
                          {radar.lat.toFixed(3)}, {radar.lon.toFixed(3)} ↗
                        </a>
                      </td>
                      <td className={pageStyles.monoCell}>{formatKm(radar.spread_km)}</td>
                      <td className={pageStyles.monoCell}>{radar.fits}</td>
                      <td title={new Date(radar.last_seen * 1000).toLocaleString()}>{formatAgo(radar.last_seen, now)}</td>
                      <td style={{ color: PIN_COLOURS[pin.tone] }}>{pin.text}</td>
                      <td className={pageStyles.monoCell}>{radar.also_on.join(', ') || '—'}</td>
                    </tr>
                  )
                })}
              </tbody>
            </table>
          </div>
        </>
      )}
    </section>
  )
}
