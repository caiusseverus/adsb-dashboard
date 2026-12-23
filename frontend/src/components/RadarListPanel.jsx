import { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import RadarMap, { MapLegend } from './RadarMap'
import RadarPanel from './RadarPanel'
import CodePanel from './CodePanel'
import RadarTable from './RadarTable'
import PinEditor from './PinEditor'
import { mapPoints, PositionControls, useMapPositions } from './RadarMapPositions'
import { reloadRadarTracks, useRadarTracks } from '../hooks/useRadarTracks'
import { useUrlState } from '../hooks/useUrlState'
import { DEFAULT_METHOD } from '../utils/radarPosition'
import { radarsKml } from '../utils/radarEllipses'
import { MAX_FEATURES, MIN_ZOOM, OSM_MARKS, OVERPASS_URL, countFeatures, markSvg, overpassQuery, parseOverpass, summariseFeatures } from '../utils/osmTowers'
import { countRadars, countCopies, formatPosition, parsePosition, radarLabel } from '../utils/radarList'
import { attentionItems } from '../utils/radarOverview'
import { listedRadars, radarRow, SORTS } from '../utils/radarTable'
import { syncState } from '../utils/radarTiming'
import { liveRadar } from '../utils/radarUnderstanding'
import { closeRadar, openRadar } from '../utils/address'
import { codeName } from '../utils/codeName'
import { glideTo } from '../utils/theme'
import pageStyles from '../pages/RadarPage.module.css'
import styles from './RadarListPanel.module.css'

const PIN_ZOOM = 14 // close enough to see an antenna on the imagery

// Asks Overpass for radar-like features in the view. Started by a click, as the
// public server asks; its answer is kept until the next search or Clear.
function useOsmTowers() {
  const [state, setState] = useState({ status: 'idle', features: [], text: '' })
  const controllerRef = useRef(null)
  const search = useCallback(async bounds => {
    controllerRef.current?.abort()
    const controller = new AbortController()
    controllerRef.current = controller
    setState({ status: 'loading', features: [], text: 'Searching…' })
    try {
      const response = await fetch(OVERPASS_URL, {
        method: 'POST',
        body: new URLSearchParams({ data: overpassQuery(bounds) }),
        signal: controller.signal,
      })
      if (response.status === 429 || response.status >= 500) throw new Error('busy')
      if (!response.ok) throw new Error(`HTTP ${response.status}`)
      const answer = await response.json()
      const features = parseOverpass(answer)
      setState({ status: 'done', features, text: summariseFeatures(features, (answer.elements?.length ?? 0) >= MAX_FEATURES) })
    } catch (error) {
      if (controller.signal.aborted) return
      setState({
        status: 'error', features: [],
        text: error.message === 'busy' ? 'OpenStreetMap search is busy. Try again in a minute.' : 'The OpenStreetMap search failed.',
      })
    }
  }, [])
  const clear = useCallback(() => {
    controllerRef.current?.abort()
    setState({ status: 'idle', features: [], text: '' })
  }, [])
  return { ...state, search, clear }
}

// The tower search's key: each kind's mark and how many were found.
function OsmKey({ counts }) {
  return (
    <>
      {Object.entries(OSM_MARKS).filter(([kind]) => kind !== 'named' || counts.named > 0).map(([kind, mark]) => (
        <span key={kind} className={styles.osmKeyItem}>
          <span className={styles.osmMark} dangerouslySetInnerHTML={{ __html: markSvg(kind) }} />
          {counts[kind]} {mark.label}
        </span>
      ))}
    </>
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

/**
 * The map, the list of radars and the open radar. iid: the code whose radars are shown, or null for
 * all; quiet: whether that code has not been heard lately; onAllCodes shows all again.
 */
export default function RadarListPanel({ iid, quiet, onAllCodes, radarId, receiver = null, debugMode = false }) {
  const { radars, copies, failed, loadedAt } = useRadarTracks()
  const [showCopies, setShowCopies] = useState(false)
  const [showSpreads, setShowSpreads] = useState(true)
  const [satellite, setSatellite] = useState(false)
  const [text, setText] = useUrlState('find', '')
  const [sort, setSort] = useUrlState('sort', 'distance', SORTS)
  const [possible, setPossible] = useUrlState('possible', false)
  const [fitRequest, setFitRequest] = useState(null)
  const [focus, setFocus] = useState(null)
  const [editingId, setEditingId] = useState(null)
  const [pinText, setPinText] = useState('')
  const [selectedMethod, setMethod] = useState(DEFAULT_METHOD)
  const [showFits, setShowFits] = useState(false)
  const [trails, setTrails] = useState(false)
  // The radars listed, and any copy open for a look or a pin: that one is shown like the rest meanwhile.
  const known = useMemo(() => radars && [...radars, ...(copies ?? []).filter(copy => copy.id != null && (copy.id === radarId || copy.id === editingId))],
    [radars, copies, radarId, editingId])
  const rows = useMemo(() => known?.map(radar => radarRow(radar, receiver)), [known, receiver])
  const openRow = radarId == null ? null : rows?.find(row => row.radar.id === radarId) ?? null
  // With no radar open, the panel shows all of the chosen code's, or else one at work: the last one, while it stays locked. Not kept until
  // the receiver's place is read, as it decides which is nearest.
  const liveIdRef = useRef(null)
  const live = openRow ?? (iid == null ? liveRadar(rows, liveIdRef.current) : null)
  if (live && receiver) liveIdRef.current = live.radar.id
  const shown = openRow?.radar ?? null
  const listedRows = rows && listedRadars(rows, { iid, text, possible, openId: radarId, sort })
  // On the map: located radars only, of the chosen code or all, and always the open one and the one being pinned.
  const drawn = useMemo(() => (known ?? []).filter(radar => radar.confirmed && (iid == null || radar.iid === iid || radar.id === radarId || radar.id === editingId)),
    [known, iid, radarId, editingId])
  const method = debugMode && editingId == null ? selectedMethod : DEFAULT_METHOD
  const snapshot = useMapPositions(method, trails && method !== DEFAULT_METHOD ? shown?.id : null)
  // The radar being pinned as it was when the editor opened: a poll that drops it from the list
  // must not lose the editor or its draft.
  const [editTarget, setEditTarget] = useState(null)
  const listed = editingId == null ? null : known?.find(radar => radar.id === editingId)
  const editing = editingId == null ? null : listed ?? editTarget
  const [saving, setSaving] = useState(false)
  const draft = editing ? parsePosition(pinText) : null
  const editingIdRef = useRef(null) // the editor open now, for a save that finishes late
  editingIdRef.current = editingId
  const dirtyRef = useRef(false)
  const [notice, setNotice] = useState(null) // about the last pin saved
  const savingRef = useRef(false)
  savingRef.current = saving
  // Held, not ended, during a save: when picking ends the map goes back to its view from before the
  // editor opened, which would lose the spot if the save failed.
  const pick = useCallback((lat, lon) => {
    if (!savingRef.current) setPinText(formatPosition(lat, lon))
  }, [])
  const satelliteBeforeRef = useRef(null) // the tiles shown before the editor opened
  const viewRef = useRef(null)
  const [mapZoom, setMapZoom] = useState(null)
  const osm = useOsmTowers()
  const now = Date.now() / 1000
  const confirmed = (radars ?? []).filter(radar => radar.confirmed)
  const locked = confirmed.filter(radar => syncState(radar.sync).key === 'locked').length
  const toCheck = attentionItems(radars, now).length

  const fromMapRef = useRef(false)
  const openOnMap = useCallback(radar => {
    if (radar.id == null) return
    fromMapRef.current = true
    openRadar(radar.id)
  }, [])

  // A radar opened anywhere but on the map is brought into view on it. One given by the address when
  // the page opens is left where the first view of all radars has it, and does not take the focus.
  const [openedHere, setOpenedHere] = useState(false)
  const openIdRef = useRef(radarId)
  const drawnRef = useRef(drawn)
  drawnRef.current = drawn
  useEffect(() => {
    if (openIdRef.current === radarId) return
    openIdRef.current = radarId
    setOpenedHere(true)
    const radar = known?.find(item => item.id === radarId)
    if (radar && !fromMapRef.current && editingIdRef.current !== radarId) {
      const [lat, lon] = mapPoints(radar, method, snapshot.rows)[0]
      setFocus({ lat, lon })
    }
    fromMapRef.current = false
  }, [radarId, known, method, snapshot.rows])

  const zoomTo = list => setFitRequest(previous => ({ points: list.flatMap(radar => mapPoints(radar, method, snapshot.rows)), n: (previous?.n ?? 0) + 1 }))
  const zoomToRef = useRef(zoomTo)
  zoomToRef.current = zoomTo
  const iidRef = useRef(iid)
  useEffect(() => {
    if (iidRef.current === iid) return
    iidRef.current = iid
    if (openIdRef.current == null) zoomToRef.current(drawnRef.current)
  }, [iid])

  // Opens the pin editor on satellite imagery. The map goes to the radar's pin, else its
  // estimated place, unless the radar is the open one and the map is already zoomed in
  // (MIN_ZOOM, as for the tower search): the antenna may have been found there.
  const editPin = radar => {
    if (saving) return
    const at = radar.pin ?? radar
    if (editingId === radar.id) {
      // Already open: show it again, keeping whatever has been typed or picked.
      setFocus({ lat: at.lat, lon: at.lon, zoom: PIN_ZOOM })
      openRadar(radar.id)
      return
    }
    if (editingId != null && dirtyRef.current
      && !window.confirm(`Discard the unsaved pin for radar ${radarLabel(editing)}?`)) return
    dirtyRef.current = false
    if (editingId == null) satelliteBeforeRef.current = satellite
    setNotice(null)
    setEditingId(radar.id)
    editingIdRef.current = radar.id
    setEditTarget(radar)
    setPinText(radar.pin ? `${radar.pin.lat}, ${radar.pin.lon}` : '')
    setSatellite(true)
    if (radar.id !== radarId || mapZoom == null || mapZoom < MIN_ZOOM) setFocus({ lat: at.lat, lon: at.lon, zoom: PIN_ZOOM })
    openRadar(radar.id)
    glideTo(document.querySelector('[data-slot="radar-list"]'))
  }

  // Saved or cancelled: back to the map as it was before. Only the editor for id
  // closes: a save that finishes after another editor was opened leaves that one be.
  const closeEditor = id => {
    if (editingIdRef.current !== id) return
    setEditingId(null)
    setEditTarget(null)
    if (satelliteBeforeRef.current != null) setSatellite(satelliteBeforeRef.current)
    satelliteBeforeRef.current = null
  }

  const saved = async (radar, stored) => {
    const read = await reloadRadarTracks()
    if (!stored) setNotice(`The pin of radar ${radarLabel(radar)} is in use but not stored yet. The server will try again; until then, a restart loses it.`)
    else if (!read) setNotice('Pin saved. The list will update when the connection returns.')
  }

  return (
    <section className={pageStyles.card} data-panel="radar-list">
      <div className={pageStyles.cardHeader}>
        <h2 className={pageStyles.cardTitle}>Radars</h2>
        {radars && (
          <span className={pageStyles.cardSub}>
            {countRadars(radars)}{confirmed.length > 0 && ` · ${locked} locked`}
            {toCheck > 0 && <button type="button" className={styles.textButton} onClick={() => glideTo(document.querySelector('[data-slot="changes"]'))}>{toCheck} to check</button>}
            {copies?.length > 0 && (
              <button type="button" className={styles.textButton} aria-expanded={showCopies} onClick={() => setShowCopies(open => !open)}>
                {countCopies(copies)}
              </button>
            )}
          </span>
        )}
      </div>
      {showCopies && copies?.length > 0 && (
        <div className={styles.copies} role="region" aria-label="False radars">
          <p>Caused by damaged replies from another radar. Pin one to keep it.</p>
          <ul>
            {copies.map(copy => (
              <li key={copy.id}>
                {radarLabel(copy)}, copy of {radarLabel(copy.ghost_of)}
                <button type="button" className={styles.textButton} disabled={saving}
                  aria-label={`Set the pin of radar ${radarLabel(copy)}`} onClick={() => editPin(copy)}>Set pin</button>
              </li>
            ))}
          </ul>
        </div>
      )}
      {failed && (
        <div className={styles.error} role="status">
          {loadedAt ? `Not updated since ${new Date(loadedAt).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })}. Retrying.` : 'Could not load the radars. Retrying.'}
        </div>
      )}
      {notice && <div className={styles.error} role="status">{notice}</div>}
      {radars == null && !failed && <div className={pageStyles.empty}>Loading…</div>}
      {radars && radars.length === 0 && <div className={pageStyles.empty}>No radars located yet. The first usually take an hour or two of traffic.</div>}
      {radars && (radars.length > 0 || receiver) && (
        <>
          <div className={styles.mapControls}>
            <label>
              <input type="checkbox" checked={showSpreads} onChange={event => setShowSpreads(event.target.checked)} /> Uncertainty areas
            </label>
            <label>
              <input type="checkbox" checked={satellite} onChange={event => setSatellite(event.target.checked)} /> Satellite
            </label>
            <button
              type="button"
              className={pageStyles.actionButton}
              disabled={mapZoom == null || mapZoom < MIN_ZOOM || osm.status === 'loading'}
              onClick={() => osm.search(viewRef.current())}
            >
              {mapZoom != null && mapZoom < MIN_ZOOM ? 'Zoom in to find towers' : 'Find towers here'}
            </button>
            {osm.status !== 'idle' && (
              <>
                <span className={osm.status === 'error' ? styles.osmError : styles.osmText} role="status">
                  {osm.status === 'done' && osm.features.length > 0 && <OsmKey counts={countFeatures(osm.features)} />}
                  {osm.text}
                </span>
                <button type="button" className={pageStyles.actionButton} onClick={osm.clear}>Hide towers</button>
              </>
            )}
            <button type="button" className={pageStyles.actionButton} disabled={drawn.length === 0} onClick={() => zoomTo(drawn)}>
              {iid == null ? 'Zoom to all' : `Zoom to ${codeName(iid)}`}
            </button>
            <button type="button" className={pageStyles.actionButton} disabled={confirmed.length === 0} onClick={() => downloadKml(radars)}>
              Download for Google Earth
            </button>
          </div>
          {editing && (
            <PinEditor
              key={`pin-${editingId}`}
              radar={editing}
              position={pinText}
              setPosition={setPinText}
              onSaved={stored => saved(editing, stored)}
              onClose={() => closeEditor(editing.id)}
              dirtyRef={dirtyRef}
              onBusy={setSaving}
              missing={!listed}
              viewing={shown && shown.id !== editingId ? radarLabel(shown) : null}
            />
          )}
          {debugMode && !editing && (
            <PositionControls
              method={method} setMethod={setMethod} snapshot={snapshot} shown={shown} radars={radars}
              showFits={showFits} setShowFits={setShowFits} trails={trails} setTrails={setTrails}
              zoom={points => setFitRequest({ points, maxZoom: 17 })}
            />
          )}
          <RadarMap
            method={method}
            snapshot={snapshot}
            showFits={showFits}
            radars={drawn}
            shown={shown}
            focus={focus}
            onSelect={openOnMap}
            showSpreads={showSpreads}
            satellite={satellite}
            onPick={editing ? pick : null}
            draft={draft}
            draftLabel={editing ? radarLabel(editing) : null}
            editingId={editingId}
            osmFeatures={osm.features}
            viewRef={viewRef}
            onZoom={setMapZoom}
            receiver={receiver}
            fitRequest={fitRequest}
          />
          <MapLegend />
        </>
      )}
      {radars && iid != null && !openRow && (
        <CodePanel iid={iid} radars={radars} current={!failed} receiver={receiver} onOpen={openRadar} onClose={onAllCodes} />
      )}
      {live && (
        <RadarPanel row={live} open={openRow != null} receiver={receiver} radars={radars} current={!failed} now={now} takeFocus={openedHere}
          editing={editing != null} onClose={closeRadar} onOpen={() => openRadar(live.radar.id)}
          onEditPin={editingId === radarId || saving ? null : () => editPin(live.radar)} />
      )}
      {radars?.length > 0 && (
        <>
          <div className={styles.listControls}>
            <input type="search" className={pageStyles.controlInput} aria-label="Find a radar" placeholder="Find a radar"
              value={text} onChange={event => setText(event.target.value)} />
            {iid == null ? (
              <>
                {radars.length > confirmed.length && (
                  <label><input type="checkbox" checked={possible} onChange={event => setPossible(event.target.checked)} /> Possible radars</label>
                )}
                <button type="button" className={styles.textButton} onClick={() => glideTo(document.querySelector('[data-slot="codes"]'))}>Choose a code</button>
              </>
            ) : (
              <span role="status">
                Code {codeName(iid)} only{quiet && ' · not heard for 5 min'}
                <button type="button" className={styles.textButton} onClick={onAllCodes}>Show all codes</button>
              </span>
            )}
          </div>
          {listedRows.length > 0
            ? <RadarTable rows={listedRows} openId={radarId} sort={sort} onSort={setSort} onOpen={openRadar} now={now} />
            : <div className={pageStyles.empty}>{text ? 'No radar matches.' : iid == null ? 'No radars located yet.' : 'No radar located on this code yet.'}</div>}
        </>
      )}
    </section>
  )
}
