import { useState, useEffect, useRef, useCallback, lazy, Suspense } from 'react'
import { liveStatus } from './utils/liveStatus'
import { useLivePreference } from './hooks/useLivePreference'
import StatsBar from './components/StatsBar'
import MlatScorecard from './components/MlatScorecard'
import MessageRateChart from './components/MessageRateChart'
import AircraftTable from './components/AircraftTable'
import AircraftDetailPanel from './components/AircraftDetailPanel'
import styles from './App.module.css'
import { useWatchlist } from './hooks/useWatchlist'
import LiveActivity from './components/LiveActivity'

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

function LiveDiagnostic({ name, title, children }) {
  const [open, toggle] = useLivePreference(name)
  return (
    <section className={styles.diagnostic}>
      <button type="button" aria-expanded={open} onClick={toggle}>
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
  const [tab, setTab] = useState('live')
  const [historyWindow, setHistoryWindow] = useState(null)
  const [replay, setReplay] = useState(null)

  const openReplay = useCallback((period, view = 'map') => {
    setSelectedIcao(null)
    setSelectedVisitTs(null)
    setReplay(period ?? { start: Math.floor(Date.now() / 1000) - 1800, duration: 1800 })
    setTab(view)
  }, [])

  const [selectedIcao, setSelectedIcao] = useState(null)
  const [exploreFilters, setExploreFilters] = useState(null)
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
    if (tab !== 'sightings') setExploreFilters(null)
    const nav = tabsRef.current
    const active = nav.querySelector('.' + styles.tabActive)
    if (!active) return
    const observer = new ResizeObserver(() => {
      nav.scrollLeft = active.offsetLeft - (nav.clientWidth - active.offsetWidth) / 2
    })
    observer.observe(nav)
    return () => observer.disconnect()
  }, [tab])

  const [selectedVisitTs, setSelectedVisitTs] = useState(null)
  const [coverageIcao, setCoverageIcao] = useState('')
  const [notableRefreshKey, setNotableRefreshKey] = useState(0)
  const [receiverPos, setReceiverPos] = useState(null)
  const [debugMode, setDebugMode] = useState(false)
  const wsRef = useRef(null)
  const retryRef = useRef(null)
  const closingRef = useRef(false)

  function handleOpenCoverage(icao) {
    setCoverageIcao(icao)
    setTab('coverage')
    setSelectedIcao(null)
    setSelectedVisitTs(null)
  }

  // Accept either a plain icao string or { icao, visitTs } from pages that
  // want to pre-select a specific visit in the detail panel.
  function handleSelectIcao(value) {
    if (value && typeof value === 'object') {
      setSelectedIcao(value.icao)
      setSelectedVisitTs(value.visitTs ?? null)
    } else {
      setSelectedIcao(value)
      setSelectedVisitTs(null)
    }
  }

  const connect = useCallback(() => {
    const ws = new WebSocket(WS_URL)
    wsRef.current = ws

    ws.onopen = () => {
      if (wsRef.current !== ws) return
      setAwaiting(true)
      setConnected(true)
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

  // Fetch receiver position once at app start so MapPage can set its initial
  // view synchronously rather than re-zooming after an async status fetch
  useEffect(() => {
    fetch(`${API_BASE}/api/status`)
      .then(r => r.ok ? r.json() : null)
      .then(d => {
        const lat = d?.config?.receiver_lat
        const lon = d?.config?.receiver_lon
        if (lat != null && lon != null) setReceiverPos([lat, lon])
        if (d?.config?.debug) setDebugMode(true)
      })
      .catch(() => {})
  }, [])

  useEffect(() => {
    if (tab === 'live') setNow(Date.now())
  }, [tab])

  useEffect(() => {
    if (tab !== 'live') return
    // Every update sets the time itself. This only counts the seconds when none comes, a little
    // late so that it does not draw the page again just before the next one.
    let timer = setTimeout(function count() {
      setNow(Date.now())
      timer = setTimeout(count, 1000)
    }, 1250)
    return () => clearTimeout(timer)
  }, [tab, frame])

  const elapsed = frame ? Math.max(0, Math.floor((now - frame.received) / 1000)) : 0
  const receiverAge = snapshot?.receiver?.last_message_age_s
  const status = tab === 'live'
    ? liveStatus(connected, awaiting, elapsed, receiverAge)
    : connected ? 'Live' : 'Reconnecting…'
  const warning = status !== 'Live'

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
            onClick={() => setTab('live')}
          >Live</button>
          <button
            className={tab === 'sky' ? styles.tabActive : styles.tab}
            onClick={() => { setReplay(null); setTab('sky') }}
          >Sky</button>
          <button
            className={tab === 'map' ? styles.tabActive : styles.tab}
            onClick={() => { setReplay(null); setTab('map') }}
          >Map</button>
          <button
            className={tab === 'history' ? styles.tabActive : styles.tab}
            onClick={() => setTab('history')}
          >History</button>
          <button
            className={tab === 'receiver' ? styles.tabActive : styles.tab}
            onClick={() => setTab('receiver')}
          >Receiver</button>
          <button
            className={tab === 'timing' ? styles.tabActive : styles.tab}
            onClick={() => setTab('timing')}
          >Timing</button>
          <button
            className={tab === 'messagefield' ? styles.tabActive : styles.tab}
            onClick={() => setTab('messagefield')}
          >Message Field</button>
          <button
            className={tab === 'coverage' ? styles.tabActive : styles.tab}
            onClick={() => { setCoverageIcao(''); setTab('coverage') }}
          >Coverage</button>
          <button
            className={tab === 'flow' ? styles.tabActive : styles.tab}
            onClick={() => setTab('flow')}
          >Flow</button>
          <button
            className={tab === 'fleet' ? styles.tabActive : styles.tab}
            onClick={() => setTab('fleet')}
          >Fleet</button>
          <button
            className={tab === 'sightings' ? styles.tabActive : styles.tab}
            onClick={() => setTab('sightings')}
          >Sightings</button>
          <button
            className={tab === 'events' ? styles.tabActive : styles.tab}
            onClick={() => setTab('events')}
          >Events</button>
          {debugMode && (
            <button
              className={tab === 'positionqa' ? styles.tabActive : styles.tab}
              onClick={() => setTab('positionqa')}
            >Position QA</button>
          )}
          <button
            className={tab === 'status' ? styles.tabActive : styles.tab}
            onClick={() => setTab('status')}
          >Status</button>
          <button
            className={tab === 'radar' ? styles.tabActive : styles.tab}
            onClick={() => setTab('radar')}
          >Radar</button>
          <button
            className={tab === 'localise' ? styles.tabActive : styles.tab}
            onClick={() => setTab('localise')}
          >Localise</button>
          <button
            className={tab === 'settings' ? styles.tabActive : styles.tab}
            onClick={() => setTab('settings')}
          >Settings</button>
        </nav>
        <span className={!warning ? styles.live : status === 'Delayed' ? styles.delayed : styles.offline}>
          {(tab === 'map' || tab === 'sky') && replay ? 'Replay' : warning ? '○ ' + status : '● Live'}
        </span>
      </header>
      <LiveActivity entries={watch.entries} frame={frame} live={tab === 'live'}
        connected={connected && !awaiting} warning={warning} now={now}
        onSelect={handleSelectIcao} />

      {tab === 'live' && (
        <main className={styles.main}>
          {snapshot ? (
            <>
              {warning && (
                <div className={styles.notice} role="status">
                  <strong>{status}</strong>
                  {status === 'Feed silent' && ` · Last receiver message ${Math.floor(receiverAge + elapsed)}s ago`}
                  {status === 'Awaiting receiver' && ' · No receiver timestamp available'}
                  {' · Last dashboard update '}{new Date(frame.received).toISOString().slice(11, 19)} UTC ({elapsed}s ago)
                </div>
              )}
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
              {connected ? 'Waiting for data…' : 'Connecting to backend…'}
            </div>
          )}
        </main>
      )}

      <Suspense fallback={null}>
        {(tab === 'map' || tab === 'sky') && replay && <ReplayMap sky={tab === 'sky'} onView={setTab} window={replay} receiver={receiverPos}
          onLive={() => setReplay(null)} onHistory={() => setTab('history')} />}
        {tab === 'map' && !replay && <MapPage onReplay={openReplay} snapshot={snapshot} onSelectIcao={handleSelectIcao} selectedIcao={selectedIcao} receiverPos={receiverPos} />}
        {tab === 'history' && <HistoryPage selection={historyWindow} onSelect={setHistoryWindow} onReplay={openReplay} />}
        {tab === 'sightings' && <SightingsPage onSelectIcao={handleSelectIcao} notableRefreshKey={notableRefreshKey}
          exploreFilters={exploreFilters} watch={watch} onSettings={() => setTab('settings')} />}
        {tab === 'receiver' && <ReceiverPage connected={connected} snapshot={snapshot} onSelectIcao={handleSelectIcao} />}
        {tab === 'timing' && <TimingPage onSelectIcao={handleSelectIcao} receiver={receiverPos} />}
        {tab === 'messagefield' && <MessageFieldPage />}
        {tab === 'coverage' && <CoveragePage connected={connected} aircraft={snapshot?.aircraft ?? []} initialIcao={coverageIcao} />}
        {tab === 'flow' && <FlowMapPage />}
        {tab === 'fleet' && <FleetPage onSelectIcao={handleSelectIcao} onExplore={filters => {
          setExploreFilters(filters)
          setTab('sightings')
          window.scrollTo(0, 0)
        }} />}
        {tab === 'events' && <EventsPage onSelectIcao={handleSelectIcao} />}
        {tab === 'sky' && !replay && <SkyView onReplay={() => openReplay(null, 'sky')} snapshot={snapshot} selectedIcao={selectedIcao} onSelectIcao={handleSelectIcao} />}
        {tab === 'positionqa' && debugMode && <PositionQualityPage />}
        {tab === 'radar' && <RadarPage debugMode={debugMode} />}
        {tab === 'localise' && <LocalisePage onSelectIcao={handleSelectIcao} />}
        {tab === 'status' && <StatusPage />}
        {tab === 'settings' && <SettingsPage />}
      </Suspense>

      {selectedIcao && (
        <AircraftDetailPanel
          icao={selectedIcao}
          initialVisitTs={selectedVisitTs}
          snapshot={snapshot}
          onClose={() => { setSelectedIcao(null); setSelectedVisitTs(null) }}
          onRefreshed={() => setNotableRefreshKey(k => k + 1)}
          onOpenCoverage={handleOpenCoverage}
          mode={tab === 'map' ? 'drawer' : 'modal'}
        />
      )}
    </div>
  )
}
