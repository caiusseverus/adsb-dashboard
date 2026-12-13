import { useCallback, useEffect, useRef, useState } from 'react'
import L from 'leaflet'
import 'leaflet/dist/leaflet.css'
import { darkTiles, satelliteTiles } from '../utils/mapTiles'
import RadarDetail from './RadarDetail'
import { radarSpread, radarsKml, spreadTooltipLines, textTooltip } from '../utils/radarEllipses'
import { countRadars, describePin, describeSync, formatAgo, formatKm, parsePosition, pinRequest, radarLabel } from '../utils/radarList'
import pageStyles from '../pages/RadarPage.module.css'
import styles from './RadarListPanel.module.css'

const API_BASE = import.meta.env.PROD ? '' : 'http://localhost:8000'
const POLL_MS = 60_000
const RADAR_COLOUR = '#bc8cff'
const SELECTED_COLOUR = '#f0883e'
const PIN_COLOURS = { good: '#3fb950', warn: '#d29922', none: '#8b949e' }
const OUTSIDE_COLOUR = '#d29922'

function useRadars() {
  const [state, setState] = useState({ radars: null, failed: false })
  const loadRef = useRef(null)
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
    loadRef.current = load
    load()
    const id = setInterval(load, POLL_MS)
    return () => {
      controller.abort()
      clearInterval(id)
    }
  }, [])
  const reload = useCallback(() => loadRef.current(), [])
  return { ...state, reload }
}

function PinEditor({ radar, onSaved, onClose }) {
  const editable = radar.pin ?? null
  const [position, setPosition] = useState(editable ? `${editable.lat}, ${editable.lon}` : '')
  const [note, setNote] = useState(editable?.note ?? '')
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState(null)
  const label = radarLabel(radar)

  async function send(pin) {
    setBusy(true)
    setError(null)
    try {
      const { path, options } = pinRequest(radar, pin)
      const response = await fetch(`${API_BASE}${path}`, options)
      if (!response.ok) throw new Error(`HTTP ${response.status}`)
      const { updated = true, persisted } = await response.json()
      if (!updated || !persisted) throw new Error('not saved')
      await onSaved()
      onClose()
    } catch {
      setError('The pin could not be saved. Please try again.')
      setBusy(false)
    }
  }

  function save(event) {
    event.preventDefault()
    const place = parsePosition(position)
    if (place) send({ ...place, note: note.trim() || null })
    else setError('Enter a latitude and longitude, such as 52.3316, 4.7178.')
  }

  function clear() {
    const name = editable.note ? `${editable.note}\n` : ''
    if (window.confirm(`Clear the pin of radar ${label}?\n\n${name}${editable.lat}, ${editable.lon}\n\nThis cannot be undone.`)) send(null)
  }

  return (
    <form className={styles.editor} onSubmit={save} aria-label={`Pin for radar ${label}`}>
      <div className={styles.editorTitle}>
        Pin for radar {label}
        <span>
          {`While code ${radar.iid}'s timing follows this radar, the timing measures from this pin and the code's period is held to this radar.`}
        </span>
      </div>
      <label>
        Latitude, longitude
        <input autoFocus className={pageStyles.controlInput} value={position} onChange={event => setPosition(event.target.value)} placeholder="52.3316, 4.7178" />
      </label>
      <label>
        Name
        <input className={pageStyles.controlInput} value={note} onChange={event => setNote(event.target.value)} maxLength={500} />
      </label>
      <div className={styles.editorButtons}>
        <button type="submit" className={pageStyles.actionButton} disabled={busy}>Save pin</button>
        {editable && <button type="button" className={pageStyles.actionButton} onClick={clear} disabled={busy}>Clear pin</button>}
        <button type="button" className={pageStyles.actionButton} onClick={onClose} disabled={busy}>Cancel</button>
      </div>
      {error && <div className={styles.error} role="alert">{error}</div>}
    </form>
  )
}

// Saves the KML of every confirmed radar's fit spread, for Google Earth.
function downloadKml(radars) {
  const generated = new Date().toISOString()
  const blob = new Blob([radarsKml(radars, generated)], { type: 'application/vnd.google-earth.kml+xml' })
  const url = URL.createObjectURL(blob)
  const link = document.createElement('a')
  link.href = url
  link.download = `radar-fit-spreads-${generated.slice(0, 10)}.kml`
  document.body.appendChild(link)
  link.click()
  link.remove()
  setTimeout(() => URL.revokeObjectURL(url), 1000)
}

function RadarMap({ radars, selectedIid, focus, onSelect, showSpreads, satellite }) {
  const mapRef = useRef(null)
  const layerRef = useRef(null)
  const spreadLayerRef = useRef(null)
  const tilesRef = useRef(null)
  const fittedRef = useRef(false)

  const mapDivRef = useCallback(node => {
    if (node) {
      const map = L.map(node, { center: [51, 2], zoom: 5 })
      spreadLayerRef.current = L.layerGroup().addTo(map)
      layerRef.current = L.layerGroup().addTo(map)
      mapRef.current = map
    } else {
      mapRef.current?.remove()
      mapRef.current = null
      fittedRef.current = false
    }
  }, [])

  useEffect(() => {
    const tiles = satellite ? satelliteTiles : darkTiles
    const layer = L.tileLayer(tiles.url, tiles.options).addTo(mapRef.current)
    layer.bringToBack()
    tilesRef.current?.remove()
    tilesRef.current = layer
  }, [satellite])

  // Where 9 in 10 of each radar's recent fits land; amber where its pin is outside.
  useEffect(() => {
    spreadLayerRef.current.clearLayers()
    if (!showSpreads) return
    for (const radar of radars) {
      const spread = radarSpread(radar)
      if (!spread?.ellipse) continue
      const outside = spread.pin && !spread.pin.inside
      const colour = radar.iid === selectedIid ? SELECTED_COLOUR : outside ? OUTSIDE_COLOUR : RADAR_COLOUR
      L.polygon(spread.outline.map(p => [p.lat, p.lon]), {
        color: colour, weight: outside ? 2.5 : 1.5, opacity: 0.9, fillColor: colour, fillOpacity: 0.08,
      })
        .bindTooltip(textTooltip(spreadTooltipLines(radar, spread)), { sticky: true })
        .on('click', () => onSelect(radar))
        .addTo(spreadLayerRef.current)
      if (radar.pin) {
        L.circleMarker([radar.pin.lat, radar.pin.lon], {
          radius: 3, color: '#ffffff', weight: 1.5, fill: false, interactive: false,
        }).addTo(spreadLayerRef.current)
      }
    }
  }, [radars, selectedIid, onSelect, showSpreads])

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
  const { radars, failed, reload } = useRadars()
  const [showSpreads, setShowSpreads] = useState(true)
  const [satellite, setSatellite] = useState(false)
  const [focus, setFocus] = useState(null)
  const [editingId, setEditingId] = useState(null)
  const [detailId, setDetailId] = useState(null)
  const editing = editingId == null ? null : radars?.find(radar => radar.id === editingId)
  const now = Date.now() / 1000

  const selectOnMap = useCallback(radar => {
    if (activeIids.has(radar.iid)) onSelectIid(radar.iid)
  }, [activeIids, onSelectIid])

  const openOnMap = useCallback(radar => {
    if (radar.id != null) setDetailId(radar.id)
    selectOnMap(radar)
  }, [selectOnMap])

  const selectInList = radar => {
    setFocus({ lat: radar.lat, lon: radar.lon })
    if (radar.id != null) setDetailId(radar.id)
    selectOnMap(radar)
  }

  return (
    <section className={pageStyles.card} data-panel="radar-list">
      <div className={pageStyles.cardHeader}>
        <div>
          <div className={pageStyles.cardTitle}>Radars</div>
          <div className={pageStyles.sectionLead}>
            Every radar found, including several sharing one code. Places come from the site fit. Each code's timing
            follows the radar whose period matches the code's, and measures from its pin, else its place; the
            fitted place wins over a pin only when the fits sit clearly elsewhere. That radar's place is the code's.
            Click a radar for its fits against its pin.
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
          <div className={styles.mapControls}>
            <label title="Where about 9 in 10 of each radar's recent fits land; amber where its pin is outside. Not a confidence region">
              <input type="checkbox" checked={showSpreads} onChange={event => setShowSpreads(event.target.checked)} /> Fit spreads
            </label>
            <label title="Satellite imagery from Esri World Imagery">
              <input type="checkbox" checked={satellite} onChange={event => setSatellite(event.target.checked)} /> Satellite
            </label>
            <button
              type="button"
              className={pageStyles.actionButton}
              onClick={() => downloadKml(radars)}
              title="Every confirmed radar's fit spread, fitted place, pin and fits, for Google Earth. Radars with the pin outside their spread come first"
            >
              Download KML
            </button>
          </div>
          <RadarMap
            radars={radars.filter(radar => radar.confirmed)}
            selectedIid={selectedIid}
            focus={focus}
            onSelect={openOnMap}
            showSpreads={showSpreads}
            satellite={satellite}
          />
          {detailId != null && radars.some(radar => radar.id === detailId) && (
            <RadarDetail key={detailId} radarId={detailId} refreshKey={radars} onClose={() => setDetailId(null)} />
          )}
          {editing && <PinEditor key={editingId} radar={editing} onSaved={reload} onClose={() => setEditingId(null)} />}
          <div className={pageStyles.tableWrap}>
            <table className={pageStyles.table}>
              <thead>
                <tr>
                  <th title="Code, then the radar's own number on that code">Radar</th>
                  <th>State</th>
                  <th>Period</th>
                  <th title="This radar's own sync: the code's own timing follows one radar on the code, each other confirmed radar is followed separately">Sync</th>
                  <th>Place</th>
                  <th title="Half of the recent fits lie within this distance of the place shown">Spread</th>
                  <th>Fits</th>
                  <th title="When this radar last had a usable site fit. Whether it is being heard now shows in Sync">Last fit</th>
                  <th>Pin</th>
                  <th title="Other codes with a radar of the same period and place">Also on code</th>
                </tr>
              </thead>
              <tbody>
                {radars.map(radar => {
                  const pin = describePin(radar)
                  const sync = describeSync(radar)
                  const stateColour = radar.confirmed ? '#3fb950' : '#8b949e'
                  return (
                    <tr
                      key={`${radar.iid}:${radar.first_seen}`}
                      className={radar.id != null && radar.id === detailId ? pageStyles.rowSelected : pageStyles.row}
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
                        {radar.timing && (
                          <span
                            className={pageStyles.statusBadge}
                            style={{ marginLeft: 4, background: '#388bfd22', color: '#388bfd', borderColor: '#388bfd55' }}
                            title={`Code ${radar.iid}'s timing follows this radar and measures from its ${radar.pin ? 'pin' : 'place'}`}
                          >
                            Timing
                          </span>
                        )}
                      </td>
                      <td className={pageStyles.monoCell}>{radar.period_s.toFixed(3)}s</td>
                      <td style={{ color: PIN_COLOURS[sync.tone] }} title={sync.title}>{sync.text}</td>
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
                      <td style={{ color: PIN_COLOURS[pin.tone] }}>
                        {pin.text}
                        <button
                          type="button"
                          className={styles.pinButton}
                          disabled={radar.id == null}
                          title={radar.id == null ? 'New radar: it can be pinned within a minute' : undefined}
                          aria-label={`${radar.pin ? 'Edit' : 'Set'} the pin of radar ${radarLabel(radar)}`}
                          onClick={event => {
                            event.stopPropagation()
                            setEditingId(radar.id)
                            selectInList(radar)
                          }}
                        >
                          {radar.pin ? 'Edit' : 'Set pin'}
                        </button>
                      </td>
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
