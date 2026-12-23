import { useState, useEffect, useMemo, useRef, useCallback, lazy, Suspense } from 'react'
import { liveReason, liveStatus } from './utils/liveStatus'
import { usePreference } from './hooks/usePreference'
import { useAddressPage, useAddressText } from './hooks/useUrlState'
import { address, changeAddress, closeAircraft, icaoAddress, openAircraft, openPage, openPageWith, periodOf, wholeNumber } from './utils/address'
import StatsBar from './components/StatsBar'
import MlatScorecard from './components/MlatScorecard'
import MessageRateChart from './components/MessageRateChart'
import AircraftTable from './components/AircraftTable'
import AircraftDetailPanel from './components/AircraftDetailPanel'
import styles from './App.module.css'
import { useWatchlist } from './hooks/useWatchlist'
import LiveActivity from './components/LiveActivity'
import ErrorBoundary from './components/ErrorBoundary'
import { RequestState } from './components/RequestState'
import SetupNotice from './components/SetupNotice'
import { setupNotice } from './utils/setupNotice'

// Page modules are lazy-loaded so heavy dependencies (Leaflet, Three.js,
// Recharts) are only fetched when the user first visits that tab.
const ReplayMap = lazy(() => import('./pages/ReplayMap'))
const HistoryPage        = lazy(() => import('./pages/HistoryPage'))
const ReceiverPage       = lazy(() => import('./pages/ReceiverPage'))
const TimingPage         = lazy(() => import('./pages/TimingPage'))
const MessageFieldPage   = lazy(() => import('./pages/MessageFieldPage'))
const FleetPage          = lazy(() => import('./pages/FleetPage'))
const CoveragePage       = lazy(() => import('./pages/CoveragePage'))
const MapPage            = lazy(() => import('./pages/MapPage'))
const FlowMapPage        = lazy(() => import('./pages/FlowMapPage'))
const EventsPage         = lazy(() => import('./pages/EventsPage'))
const SightingsPage      = lazy(() => import('./pages/SightingsPage'))
const StatusPage         = lazy(() => import('./pages/StatusPage'))
const SettingsPage       = lazy(() => import('./pages/SettingsPage'))
const SkyView            = lazy(() => import('./pages/SkyView'))
const PositionQualityPage = lazy(() => import('./pages/PositionQualityPage'))
const RadarPage           = lazy(() => import('./pages/RadarPage'))
const LocalisePage        = lazy(() => import('./pages/LocalisePage'))

const API_BASE = import.meta.env.PROD ? '' : 'http://localhost:8000'

const WS_URL = import.meta.env.PROD
  ? `${window.location.protocol === 'https:' ? 'wss' : 'ws'}://${window.location.host}/ws`
  : 'ws://localhost:8000/ws'

// The pages that show what is being received now, where old data needs a warning.
const LIVE_TABS = new Set(['live', 'sky', 'map', 'receiver', 'timing', 'messagefield', 'coverage', 'radar', 'localise'])

const PAGES = new Set(['live', 'sky', 'map', 'history', 'receiver', 'timing', 'messagefield', 'coverage', 'flow', 'fleet',
  'sightings', 'events', 'positionqa', 'status', 'radar', 'localise', 'settings'])

function openReplay(period, view = 'map') {
  const { start, duration } = period ?? { start: Math.floor(Date.now() / 1000) - 1800, duration: 1800 }
  openPage(view, { replay: start, 'replay-length': duration })
}

const endReplay = () => changeAddress({ replay: null, 'replay-length': null, 'replay-hour': null }, true)

// Pages give an ICAO address, or { icao, visitTs } to choose one visit in the panel.
function handleSelectIcao(value) {
  if (value && typeof value === 'object') openAircraft(value.icao, value.visitTs)
  else openAircraft(value)
}

const handleOpenCoverage = icao => openPage('coverage', { focus: icao })

function LiveDiagnostic({ name, title, children }) {
  const [open, setOpen] = usePreference('live.' + name, false)
  return (
    <section className={styles.diagnostic}>
      <button type="button" aria-expanded={open} onClick={() => setOpen(!open)}>
        <span aria-hidden="true">{open ? '▾' : '▸'}</span> {title}
      </button>
      {open && children}
    </section>
  )
}

export default function App() {
  const [frame, setFrame] = useState(null)
  const snapshot = frame?.data
  const [awaiting, setAwaiting] = useState(true)
  const [now, setNow] = useState(Date.now)
  const [connected, setConnected] = useState(false)
  const [lost, setLost] = useState(false)
  const [debugMode, setDebugMode] = useState(false)
  const [settingsRead, setSettingsRead] = useState(false)
  const page = useAddressPage()
  const tab = !PAGES.has(page) || (page === 'positionqa' && settingsRead && !debugMode) ? 'live' : page
  const selectedIcao = icaoAddress(useAddressText('icao') ?? '') ?? null
  const selectedVisitTs = wholeNumber(useAddressText('visit') ?? '') ?? null
  const replayStart = useAddressText('replay')
  const replayLength = useAddressText('replay-length')
  const replay = useMemo(() => periodOf(replayStart, replayLength), [replayStart, replayLength])
  const watch = useWatchlist(tab, !!selectedIcao)
  const tabsRef = useRef(null)
  const headerRef = useRef(null)
  useEffect(() => {
    if (tab !== 'radar') return
    const header = headerRef.current
    const layout = header.parentElement
    // The sticky menu scrolls out when its viewport-height container ends.
    const alignToolbar = () => {
      const visible = Math.max(0, header.getBoundingClientRect().bottom)
      layout.style.setProperty('--app-header-height', visible + 'px')
    }
    const observer = new ResizeObserver(alignToolbar)
    observer.observe(header)
    observer.observe(layout)
    alignToolbar()
    window.addEventListener('scroll', alignToolbar, { passive: true })
    return () => {
      window.removeEventListener('scroll', alignToolbar)
      observer.disconnect()
      layout.style.removeProperty('--app-header-height')
    }
  }, [tab])

  useEffect(() => {
    const nav = tabsRef.current
    const active = nav.querySelector('.' + styles.tabActive)
    if (!active) return
    const observer = new ResizeObserver(() => {
      nav.scrollLeft = active.offsetLeft - (nav.clientWidth - active.offsetWidth) / 2
    })
    observer.observe(nav)
    return () => observer.disconnect()
  }, [tab])

  const [notableRefreshKey, setNotableRefreshKey] = useState(0)
  const [receiverPos, setReceiverPos] = useState(null)
  const [homeCountry, setHomeCountry] = useState(null)
  const [receiverSource, setReceiverSource] = useState(null)
  const wsRef = useRef(null)
  const retryRef = useRef(null)
  const closingRef = useRef(false)

  const connect = useCallback(() => {
    const ws = new WebSocket(WS_URL)
    wsRef.current = ws

    ws.onopen = () => {
      if (wsRef.current !== ws) return
      setAwaiting(true)
      setConnected(true)
      setLost(false)
      clearTimeout(retryRef.current)
    }
    ws.onmessage = (e) => {
      try {
        if (wsRef.current !== ws) return
        const data = JSON.parse(e.data)
        if (!Array.isArray(data?.aircraft) || !Array.isArray(data.rate_history)) return
        const received = Date.now()
        setFrame({ data, received })
        setNow(received)
        setAwaiting(false)
      } catch {
        // ignore malformed frames
      }
    }
    ws.onclose = () => {
      if (wsRef.current !== ws) return
      setConnected(false)
      setLost(true)
      // Skip reconnect if this close was triggered by our own cleanup
      if (!closingRef.current && wsRef.current === ws) {
        retryRef.current = setTimeout(connect, 3000)
      }
    }
    ws.onerror = () => {
      // Don't close — let onclose handle reconnection
    }
  }, [])

  useEffect(() => {
    closingRef.current = false
    connect()
    return () => {
      closingRef.current = true
      clearTimeout(retryRef.current)
      wsRef.current?.close()
    }
  }, [connect])

  // Fetch the receiver position before MapPage is opened so that it can set its
  // initial view synchronously rather than re-zooming after an async status fetch.
  // Read again on each connection: the server may have been down, or restarted with new settings.
  useEffect(() => {
    if (!connected) return
    const controller = new AbortController()
    let timer
    async function read() {
      let config
      try {
        const response = await fetch(`${API_BASE}/api/status`, { signal: controller.signal })
        if (response.ok) config = (await response.json()).config
      } catch { /* tried again below */ }
      if (controller.signal.aborted) return
      const { receiver_lat: lat, receiver_lon: lon } = config ?? {}
      const placed = lat != null && lon != null
      if (config) {
        setReceiverPos(old => !placed ? null : old?.[0] === lat && old?.[1] === lon ? old : [lat, lon])
        setHomeCountry(config.home_country ?? null)
        setReceiverSource(config.receiver_source ?? null)
        setDebugMode(!!config.debug)
        setSettingsRead(true)
      }
      // readsb can give the server its location a little after the start.
      if (!placed) timer = setTimeout(read, config ? 60_000 : 5_000)
    }
    read()
    return () => {
      controller.abort()
      clearTimeout(timer)
    }
  }, [connected])

  useEffect(() => {
    // Every update sets the time itself. This only counts the seconds when none comes, a little
    // late so that it does not draw the page again just before the next one.
    let timer = setTimeout(function count() {
      setNow(Date.now())
      timer = setTimeout(count, 1000)
    }, 1250)
    return () => clearTimeout(timer)
  }, [frame])

  const elapsed = frame ? Math.max(0, Math.floor((now - frame.received) / 1000)) : 0
  const receiverAge = snapshot?.receiver?.last_message_age_s
  const status = liveStatus({ connected, lost, awaiting, elapsed, receiverAge })
  const warning = status !== 'Live'
  const replaying = (tab === 'map' || tab === 'sky') && !!replay
  // Short delays show in the header only, so that the page does not jump for each one.
  const passing = status === 'Delayed' || status === 'Connecting…' || status === 'Waiting for data'
  // With nothing received yet, the Live page says so itself.
  const notice = warning && !passing && !replaying && LIVE_TABS.has(tab) && (!!frame || tab !== 'live')
  const reason = liveReason(status, { elapsed, receiverAge, source: receiverSource })

  const setup = setupNotice(replaying ? 'replay' : tab, settingsRead ? { receiver: receiverPos, homeCountry } : null)

  // The live map holds the panel beside the map. Elsewhere it is drawn over the page.
  const panelInMap = tab === 'map' && !replay
  // The key starts the panel afresh, so nothing of one aircraft is left when another is chosen.
  const aircraftPanel = selectedIcao && (
    <ErrorBoundary key={selectedIcao} message="Aircraft details could not be shown." onClose={closeAircraft}>
      <AircraftDetailPanel
        icao={selectedIcao}
        initialVisitTs={selectedVisitTs}
        snapshot={snapshot}
        onClose={closeAircraft}
        onRefreshed={() => setNotableRefreshKey(k => k + 1)}
        onOpenCoverage={handleOpenCoverage}
        mode={panelInMap ? 'drawer' : 'modal'}
        liveWarning={warning && !passing ? status : null}
      />
    </ErrorBoundary>
  )

  return (
    <div className={tab === 'fleet' || tab === 'sightings' ? styles.reportLayout : styles.layout}>
      <header ref={headerRef} className={styles.header}>
        <div className={styles.title}>
          <span className={styles.titleIcon}>📡</span>
          ADS-B Dashboard
        </div>
        <nav ref={tabsRef} className={styles.tabs} aria-label="Dashboard pages">
          <button
            className={tab === 'live' ? styles.tabActive : styles.tab}
            onClick={() => openPage('live')}
          >Live</button>
          <button
            className={tab === 'sky' ? styles.tabActive : styles.tab}
            onClick={() => openPage('sky')}
          >Sky</button>
          <button
            className={tab === 'map' ? styles.tabActive : styles.tab}
            onClick={() => openPage('map')}
          >Map</button>
          <button
            className={tab === 'history' ? styles.tabActive : styles.tab}
            onClick={() => openPage('history')}
          >History</button>
          <button
            className={tab === 'receiver' ? styles.tabActive : styles.tab}
            onClick={() => openPage('receiver')}
          >Receiver</button>
          <button
            className={tab === 'timing' ? styles.tabActive : styles.tab}
            onClick={() => openPage('timing')}
          >Timing</button>
          <button
            className={tab === 'messagefield' ? styles.tabActive : styles.tab}
            onClick={() => openPage('messagefield')}
          >Message Field</button>
          <button
            className={tab === 'coverage' ? styles.tabActive : styles.tab}
            onClick={() => openPage('coverage')}
          >Coverage</button>
          <button
            className={tab === 'flow' ? styles.tabActive : styles.tab}
            onClick={() => openPage('flow')}
          >Flow</button>
          <button
            className={tab === 'fleet' ? styles.tabActive : styles.tab}
            onClick={() => openPage('fleet')}
          >Fleet</button>
          <button
            className={tab === 'sightings' ? styles.tabActive : styles.tab}
            onClick={() => openPage('sightings')}
          >Sightings</button>
          <button
            className={tab === 'events' ? styles.tabActive : styles.tab}
            onClick={() => openPage('events')}
          >Events</button>
          {debugMode && (
            <button
              className={tab === 'positionqa' ? styles.tabActive : styles.tab}
              onClick={() => openPage('positionqa')}
            >Position QA</button>
          )}
          <button
            className={tab === 'status' ? styles.tabActive : styles.tab}
            onClick={() => openPage('status')}
          >Status</button>
          <button
            className={tab === 'radar' ? styles.tabActive : styles.tab}
            onClick={() => openPage('radar')}
          >Radar</button>
          <button
            className={tab === 'localise' ? styles.tabActive : styles.tab}
            onClick={() => openPage('localise')}
          >Localise</button>
          <button
            className={tab === 'settings' ? styles.tabActive : styles.tab}
            onClick={() => openPage('settings')}
          >Settings</button>
        </nav>
        <span className={!warning ? styles.live : passing ? styles.delayed : styles.offline}>
          {replaying ? 'Replay' : warning ? '○ ' + status : '● Live'}
        </span>
      </header>
      {notice && (
        <div className={styles.notice}>
          {/* Only the state is announced: the times beside it change every second. */}
          <strong role="status">{status}</strong>
          {reason && ` · ${reason}`}
          {frame && ` · Updated ${new Date(frame.received).toISOString().slice(11, 19)} UTC`}
        </div>
      )}
      <ErrorBoundary resetKey={tab} message="Live activity could not be shown.">
        <LiveActivity entries={watch.entries} frame={frame} live={tab === 'live'}
          connected={connected && !awaiting} warning={warning} now={now}
          onSelect={handleSelectIcao} />
      </ErrorBoundary>

      {setup && <SetupNotice notice={setup} />}

      {/* resetKey, not key: the replay keeps its place when it moves between Map and Sky. */}
      <ErrorBoundary resetKey={`${tab} ${!!replay}`}>
      {tab === 'live' && (
        <main className={notice ? `${styles.main} ${styles.old}` : styles.main}>
          {snapshot ? (
            <>
              <StatsBar snapshot={snapshot} />
              <AircraftTable watchlist={watch.watchlist} elapsed={elapsed} aircraft={snapshot.aircraft} onSelectIcao={handleSelectIcao} queueSize={snapshot.hexdb_queue_size ?? 0} />
              <LiveDiagnostic name="rates" title="Traffic and message rate · UTC">
                <MessageRateChart data={snapshot.rate_history} />
              </LiveDiagnostic>
              {(snapshot.mlat_total ?? 0) > 0 && (
                <LiveDiagnostic name="networks" title="MLAT network quality">
                  <MlatScorecard aircraft={snapshot.aircraft} />
                </LiveDiagnostic>
              )}
            </>
          ) : (
            <div className={styles.waiting}>
              {connected ? 'Waiting for data…' : lost ? 'Cannot reach the dashboard server. Retrying.'
                : 'Connecting to the dashboard server…'}
            </div>
          )}
        </main>
      )}

      {!setup?.replacesPage && <Suspense fallback={<RequestState resource={{}} name="the page" />}>
        {(tab === 'map' || tab === 'sky') && replay && <ReplayMap sky={tab === 'sky'} onView={view => openPage(view, { replay: replay.start, 'replay-length': replay.duration, 'replay-hour': address().params.get('replay-hour') })} window={replay} receiver={receiverPos}
          onLive={endReplay} onHistory={() => openPage('history')} />}
        {tab === 'map' && !replay && <MapPage old={notice} onReplay={openReplay} snapshot={snapshot} onSelectIcao={handleSelectIcao} selectedIcao={selectedIcao} receiverPos={receiverPos}>{aircraftPanel}</MapPage>}
        {tab === 'history' && <HistoryPage onReplay={openReplay} />}
        {tab === 'sightings' && <SightingsPage onSelectIcao={handleSelectIcao} notableRefreshKey={notableRefreshKey}
          watch={watch} onSettings={() => openPage('settings')} />}
        {tab === 'receiver' && <ReceiverPage connected={connected} snapshot={snapshot} onSelectIcao={handleSelectIcao} />}
        {tab === 'timing' && <TimingPage onSelectIcao={handleSelectIcao} receiver={receiverPos} />}
        {tab === 'messagefield' && <MessageFieldPage />}
        {tab === 'coverage' && <CoveragePage connected={connected} aircraft={snapshot?.aircraft ?? []} />}
        {tab === 'flow' && <FlowMapPage />}
        {tab === 'fleet' && <FleetPage onSelectIcao={handleSelectIcao} onExplore={filters => {
          openPageWith('sightings', { ...filters, days: filters.days ?? 'all' })
          window.scrollTo(0, 0)
        }} />}
        {tab === 'events' && <EventsPage onSelectIcao={handleSelectIcao} />}
        {tab === 'sky' && !replay && <SkyView onReplay={() => openReplay(null, 'sky')} snapshot={snapshot} selectedIcao={selectedIcao} onSelectIcao={handleSelectIcao} />}
        {tab === 'positionqa' && debugMode && <PositionQualityPage />}
        {tab === 'radar' && <RadarPage debugMode={debugMode} />}
        {tab === 'localise' && <LocalisePage onSelectIcao={handleSelectIcao} />}
        {tab === 'status' && <StatusPage />}
        {tab === 'settings' && <SettingsPage />}
      </Suspense>}
      </ErrorBoundary>

      {!panelInMap && aircraftPanel}
    </div>
  )
}
