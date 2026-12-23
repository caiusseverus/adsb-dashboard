import { useState, useEffect, useCallback } from 'react'
import styles from './StatusPage.module.css'
import BenchmarkPanel from './BenchmarkPanel'
import { fmtBytes } from '../utils/format'
import { responseError } from '../utils/serverError'

const API_BASE = import.meta.env.PROD ? '' : 'http://localhost:8000'

const TABLE_DESCRIPTIONS = {
  minute_stats:           { label: 'Minute stats',          desc: 'Per-minute aggregate receiver metrics (msg rate, aircraft count, signal)' },
  minute_df_counts:       { label: 'DF counts / minute',    desc: 'Per-minute breakdown of Mode-S downlink format message counts' },
  minute_type_counts:     { label: 'Type counts / minute',  desc: 'Per-minute aircraft count by ICAO type code' },
  minute_operator_counts: { label: 'Operator counts / min', desc: 'Per-minute aircraft count by operator' },
  daily_aircraft_seen:    { label: 'Daily aircraft seen',   desc: 'One row per aircraft per day; used to compute unique daily counts' },
  day_stats:              { label: 'Day stats',             desc: 'Daily rollup of aggregate metrics; kept permanently' },
  aircraft_registry:      { label: 'Aircraft registry',     desc: 'All aircraft ever seen; enrichment data, flags; kept permanently' },
  coverage_samples:       { label: 'Coverage samples',      desc: 'Per-minute range/bearing/altitude samples; used for polar plot and range charts' },
  acas_events:            { label: 'ACAS events',           desc: 'Decoded TCAS/ACAS Resolution Advisory events' },
  squawk_events:          { label: 'Emergency squawks',     desc: 'Emergency squawk observations (7700/7600/7500); 90-day retention' },
}

function fmtRows(n) {
  return n?.toLocaleString() ?? '—'
}

const DATE_FMT = { day: 'numeric', month: 'short', year: 'numeric' }

function fmtTs(ts) {
  if (!ts) return '—'
  // date strings arrive as "YYYY-MM-DD"; append time so Date parses in local tz
  const d = typeof ts === 'string'
    ? new Date(ts + 'T00:00:00')
    : new Date(ts * 1000)
  return d.toLocaleDateString('en-GB', DATE_FMT)  // e.g. "5 Mar 2026"
}

function RetentionBadge({ expires, retainDays }) {
  if (!expires) {
    return <span className={styles.permanent}>Permanent</span>
  }
  return <span className={styles.expiring}>{retainDays}d retention</span>
}

export default function StatusPage() {
  // Fast fetch — config, pi_health, notifications (renders immediately)
  const [status, setStatus]         = useState(null)
  // Slow fetch — table row counts, sizes, backup (fills in lazily)
  const [tableData, setTableData]   = useState(null)
  const [tablesLoading, setTablesLoading] = useState(true)

  useEffect(() => {
    let timer, stopped = false
    const load = () => fetch(`${API_BASE}/api/status`)
      .then(r => r.ok ? r.json() : null)
      .then(d => {
        if (stopped) return
        setStatus(d)
        // Follow the first terrain download until it ends.
        if (d?.terrain_progress) timer = setTimeout(load, 5000)
      })
      .catch(() => { if (!stopped) setStatus(old => old ?? {}) })
    load()
    return () => {
      stopped = true
      clearTimeout(timer)
    }
  }, [])

  useEffect(() => {
    fetch(`${API_BASE}/api/status/tables`)
      .then(r => r.ok ? r.json() : null)
      .then(d => { setTableData(d); setTablesLoading(false) })
      .catch(() => setTablesLoading(false))
  }, [])

  // Render the shell immediately once config arrives; tables fill in behind it
  if (!status) return <main className={styles.main}><div className={styles.empty}>Loading…</div></main>

  const cfg    = status.config ?? {}
  const tables = tableData?.tables ?? []
  const db_size_bytes = tableData?.db_size_bytes ?? null

  return (
    <main className={styles.main}>
      {/* Summary header */}
      <div className={styles.summaryRow}>
        <div className={styles.summaryCard}>
          <div className={styles.summaryLabel}>Database size</div>
          <div className={styles.summaryValue}>{tablesLoading ? '…' : fmtBytes(db_size_bytes)}</div>
        </div>
        <div className={styles.summaryCard}>
          <div className={styles.summaryLabel}>Total aircraft</div>
          <div className={styles.summaryValue}>
            {tablesLoading ? '…' : fmtRows(tables.find(t => t.table === 'aircraft_registry')?.rows)}
          </div>
        </div>
        <div className={styles.summaryCard}>
          <div className={styles.summaryLabel}>ACAS events</div>
          <div className={styles.summaryValue}>
            {tablesLoading ? '…' : fmtRows(tables.find(t => t.table === 'acas_events')?.rows)}
          </div>
        </div>
        <div className={styles.summaryCard}>
          <div className={styles.summaryLabel}>Coverage samples</div>
          <div className={styles.summaryValue}>
            {tablesLoading ? '…' : fmtRows(tables.find(t => t.table === 'coverage_samples')?.rows)}
          </div>
        </div>
      </div>

      {cfg.native_decoder === false && (
        <div className={styles.debugError} role="alert">
          The fast message decoder is not available, so messages are decoded by the slower Python one.
          Build it with <code>make -C backend/native</code> and restart.
          {cfg.native_decoder_error && ` Reason: ${cfg.native_decoder_error}`}
        </div>
      )}

      {status.terrain_progress && (
        <p className={styles.progressNote}>
          Preparing terrain: map tile {status.terrain_progress.tile} of {status.terrain_progress.total}.
          Each missing tile is downloaded once, 0.7 MB or more. The rest of the dashboard works meanwhile.
        </p>
      )}

      {/* Table breakdown */}
      <div className={styles.card}>
        <div className={styles.cardHeader}>
          <span className={styles.cardTitle}>Storage breakdown by table</span>
        </div>
        {tablesLoading ? (
          <div className={styles.empty}>Loading table stats…</div>
        ) : (
          <>
            <table className={styles.table}>
              <thead>
                <tr>
                  <th>Table</th>
                  <th>Description</th>
                  <th className={styles.num}>Rows</th>
                  <th className={styles.num}>Size</th>
                  <th>Oldest record</th>
                  <th>Newest record</th>
                  <th>Retention</th>
                </tr>
              </thead>
              <tbody>
                {tables.map(t => {
                  const meta = TABLE_DESCRIPTIONS[t.table] ?? { label: t.table, desc: '' }
                  return (
                    <tr key={t.table}>
                      <td className={styles.tableName}>{meta.label}</td>
                      <td className={styles.desc}>{meta.desc}</td>
                      <td className={styles.num}>{fmtRows(t.rows)}</td>
                      <td className={styles.num}>{fmtBytes(t.size_bytes)}</td>
                      <td className={styles.muted}>{fmtTs(t.oldest)}</td>
                      <td className={styles.muted}>{fmtTs(t.newest)}</td>
                      <td><RetentionBadge expires={t.expires} retainDays={t.retain_days} /></td>
                    </tr>
                  )
                })}
              </tbody>
            </table>
            <div className={styles.tableNote}>
              Table sizes include associated indexes. Remaining difference from total is SQLite free-page pool (space reclaimed from deleted rows, reused on next write).
            </div>
          </>
        )}
      </div>

      {/* Developer tools: the server serves their routes only with DEBUG_TOOLS */}
      {cfg.debug && <>
        <AircraftDebug />
        <TypeManufacturerDebug />
        <BenchmarkPanel />
      </>}

      {/* Acknowledgements */}
      <div className={styles.card}>
        <div className={styles.cardHeader}>
          <span className={styles.cardTitle}>Data sources &amp; acknowledgements</span>
        </div>
        <div className={styles.ackGrid}>
          <AckItem
            name="ADS-B Exchange"
            url="https://www.adsbexchange.com"
            desc="Aircraft enrichment data (registration, operator, type, military flag)"
          />
          <AckItem
            name="hexdb.io"
            url="https://hexdb.io"
            desc="Aircraft registration and type lookup by ICAO hex address"
          />
          <AckItem
            name="tar1090"
            url="https://github.com/wiedehopf/tar1090"
            desc="Aircraft database (tar1090-db) used for local registration lookup"
          />
          <AckItem
            name="Planespotters.net"
            url="https://www.planespotters.net"
            desc="Aircraft photos displayed in the aircraft detail panel"
          />
        </div>
      </div>

      {/* Config */}
      <div className={styles.card}>
        <div className={styles.cardHeader}>
          <span className={styles.cardTitle}>Active configuration</span>
        </div>
        <div className={styles.configGrid}>
          <ConfigRow label="Minute stats retention"  value={`${cfg.minute_stats_retention_days} days`} />
          <ConfigRow label="Coverage retention"      value={`${cfg.coverage_retention_days} days`} />
          <ConfigRow label="ACAS events retention"   value={`${cfg.acas_retention_days} days`} />
          <ConfigRow label="Ghost filter threshold"  value={cfg.ghost_filter_msgs > 0 ? `${cfg.ghost_filter_msgs} messages` : 'Disabled'} />
          <ConfigRow label="Rare type threshold"     value={`≤ ${cfg.rare_threshold} aircraft of type`} />
        </div>
      </div>
    </main>
  )
}

function AckItem({ name, url, desc }) {
  return (
    <div className={styles.ackItem}>
      <a href={url} target="_blank" rel="noopener noreferrer" className={styles.ackLink}>{name}</a>
      <span className={styles.ackDesc}>{desc}</span>
    </div>
  )
}

function ConfigRow({ label, value }) {
  return (
    <div className={styles.configRow}>
      <span className={styles.configLabel}>{label}</span>
      <span className={styles.configValue}>{value}</span>
    </div>
  )
}

// ---------------------------------------------------------------------------
// Aircraft debug lookup
// ---------------------------------------------------------------------------

const DEBUG_FIELDS = [
  { key: 'country',       label: 'Country' },
  { key: 'registration',  label: 'Registration' },
  { key: 'type_code',     label: 'Type code' },
  { key: 'operator',      label: 'Operator' },
  { key: 'manufacturer',  label: 'Manufacturer' },
  { key: 'year',          label: 'Year' },
  { key: 'military',      label: 'Military' },
]

// Map each source's field names to the canonical field keys
function extractField(source, sourceKey, field) {
  if (!source || Object.keys(source).length === 0) return null
  if (sourceKey === 'icao_block') {
    return field === 'country' ? (source.country || null) : null
  }
  if (sourceKey === 'adsbexchange') {
    const map = { country: null, registration: source.reg, type_code: source.icaotype,
      operator: source.ownop, manufacturer: source.manufacturer, year: source.year,
      military: source.mil != null ? (source.mil ? 'Yes' : 'No') : null }
    return map[field] ?? null
  }
  if (sourceKey === 'hexdb') {
    const map = { country: source.Country, registration: source.Registration,
      type_code: source.ICAOTypeCode, operator: source.RegisteredOwners,
      manufacturer: source.Manufacturer, year: source.Year, military: null }
    return map[field] ?? null
  }
  if (sourceKey === 'tar1090') {
    const map = { country: null, registration: source.Registration,
      type_code: source.ICAOTypeCode, operator: source.RegisteredOwners,
      manufacturer: source.Manufacturer, year: source.Year, military: null }
    return map[field] ?? null
  }
  if (sourceKey === 'registry') {
    const v = source[field]
    if (field === 'military') return v != null ? (v ? 'Yes' : 'No') : null
    return v ?? null
  }
  return null
}

const SOURCES = [
  { key: 'icao_block',   label: 'ICAO block',    overrideable: true  },
  { key: 'adsbexchange', label: 'ADSBExchange',  overrideable: true  },
  { key: 'hexdb',        label: 'hexdb.io',       overrideable: true  },
  { key: 'tar1090',      label: 'tar1090-db',     overrideable: true  },
  { key: 'registry',     label: 'Registry (current)', overrideable: false },
]

function AircraftDebug() {
  const [input,    setInput]    = useState('')
  const [result,   setResult]   = useState(null)
  const [live,     setLive]     = useState(null)   // live in-memory state (pos QA)
  const [loading,  setLoading]  = useState(false)
  const [error,    setError]    = useState(null)
  const [override, setOverride] = useState(null)  // {field, value, status}

  const lookup = useCallback(async () => {
    const icao = input.trim().toUpperCase()
    if (!/^[0-9A-F]{6}$/.test(icao)) {
      setError('Enter a 6-character hex ICAO (e.g. 3C6444)')
      return
    }
    setLoading(true); setError(null); setResult(null); setLive(null); setOverride(null)
    try {
      const [r, rl] = await Promise.all([
        fetch(`${API_BASE}/api/debug/aircraft/${icao}`),
        fetch(`${API_BASE}/api/debug/aircraft/${icao}/live`),
      ])
      if (!r.ok) throw new Error(`HTTP ${r.status}`)
      setResult(await r.json())
      if (rl.ok) setLive(await rl.json())
    } catch (e) {
      setError(String(e))
    } finally {
      setLoading(false)
    }
  }, [input])

  const applyOverride = useCallback(async (field, value) => {
    if (!result) return
    const { label } = DEBUG_FIELDS.find(f => f.key === field)
    const current = extractField(result.registry, 'registry', field)
    if (!window.confirm(`Change the stored ${label.toLowerCase()} of ${result.icao}?\n\nNow: ${current ?? 'none'}\nNew: ${value}\n\nThis cannot be undone.`)) return
    setOverride({ field, value, status: 'saving' })
    try {
      const r = await fetch(`${API_BASE}/api/debug/aircraft/${result.icao}/override`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ field, value: String(value) }),
      })
      if (!r.ok) throw new Error(await responseError(r))
      setOverride({ field, value, status: 'ok' })
      // Refresh registry row
      const fresh = await fetch(`${API_BASE}/api/debug/aircraft/${result.icao}`)
      if (fresh.ok) setResult(await fresh.json())
    } catch (e) {
      setOverride({ field, value, status: 'error', msg: e.message })
    }
  }, [result])

  return (
    <div className={styles.card}>
      <div className={styles.cardHeader}>
        <span className={styles.cardTitle}>Aircraft data source debug</span>
      </div>
      <div style={{ display: 'flex', gap: '0.6rem', marginBottom: '1.25rem', alignItems: 'center' }}>
        <input
          className={styles.icaoInput}
          placeholder="ICAO hex (e.g. 3C6444)"
          value={input}
          onChange={e => setInput(e.target.value.toUpperCase().slice(0, 6))}
          onKeyDown={e => e.key === 'Enter' && lookup()}
          maxLength={6}
          spellCheck={false}
        />
        <button className={styles.lookupBtn} onClick={lookup} disabled={loading}>
          {loading ? 'Looking up…' : 'Look up'}
        </button>
      </div>

      {error && <div className={styles.debugError}>{error}</div>}

      {override?.status === 'ok' && (
        <div className={styles.debugOk}>
          Override saved: {override.field} = {String(override.value)}
        </div>
      )}
      {override?.status === 'error' && (
        <div className={styles.debugError}>Override failed: {override.msg}</div>
      )}

      {live && (
        <div style={{ marginBottom: '1.25rem' }}>
          <div className={styles.cardTitle} style={{ marginBottom: '0.5rem' }}>Live position state</div>
          <table className={styles.debugTable}>
            <tbody>
              {[
                ['Pos source',     live.pos_source ?? '—'],
                ['Rejected count', live.pos_rejected_count],
                ['Reliable odd',   live.pos_reliable_odd],
                ['Reliable even',  live.pos_reliable_even],
                ['Pos confident',  String(live.pos_confident)],
                ['Pos global',     String(live.pos_global)],
                ['MLAT',           String(live.mlat)],
                ['MLAT source',    live.mlat_source ?? '—'],
                ['Last pos age',   live.last_pos_age != null ? `${live.last_pos_age}s` : '—'],
              ].map(([label, val]) => (
                <tr key={label}>
                  <td className={styles.debugFieldName}>{label}</td>
                  <td className={styles.debugCell}>{String(val)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}

      {result && (
        <div style={{ overflowX: 'auto' }}>
          <table className={styles.debugTable}>
            <thead>
              <tr>
                <th className={styles.debugFieldCol}>Field</th>
                {SOURCES.map(s => <th key={s.key}>{s.label}</th>)}
              </tr>
            </thead>
            <tbody>
              {DEBUG_FIELDS.map(({ key, label }) => (
                <tr key={key}>
                  <td className={styles.debugFieldName}>{label}</td>
                  {SOURCES.map(src => {
                    const val = extractField(result[src.key], src.key, key)
                    const isRegistry = src.key === 'registry'
                    const canOverride = src.overrideable && val && key !== 'military'
                    return (
                      <td key={src.key}
                        className={`${styles.debugCell} ${isRegistry ? styles.debugRegistry : ''}`}
                      >
                        {val != null
                          ? String(val)
                          : <span className={styles.debugMissing}>—</span>
                        }
                        {canOverride && <button type="button" className={styles.useBtn}
                          aria-label={`Use ${val} from ${src.label} as the ${label.toLowerCase()}`}
                          disabled={!result.registry || override?.status === 'saving'}
                          onClick={() => applyOverride(key, val)}>Use</button>}
                      </td>
                    )
                  })}
                </tr>
              ))}
            </tbody>
          </table>
          <div style={{ marginTop: '0.6rem', fontSize: '0.72rem', color: 'var(--text-muted)' }}>
            Use writes that value to the registry.
          </div>
        </div>
      )}
    </div>
  )
}

// ---------------------------------------------------------------------------
// Type code manufacturer assignment
// ---------------------------------------------------------------------------

function TypeManufacturerDebug() {
  const [input,    setInput]    = useState('')
  const [result,   setResult]   = useState(null)
  const [loading,  setLoading]  = useState(false)
  const [error,    setError]    = useState(null)
  const [mfrInput, setMfrInput] = useState('')
  const [saveStatus, setSaveStatus] = useState(null)  // 'saving' | 'ok' | 'error' | 'deleted'

  const lookup = useCallback(async () => {
    const tc = input.trim().toUpperCase()
    if (!tc) return
    setLoading(true); setError(null); setResult(null); setSaveStatus(null)
    try {
      const r = await fetch(`${API_BASE}/api/debug/type/${tc}`)
      if (!r.ok) throw new Error(`HTTP ${r.status}`)
      const data = await r.json()
      setResult(data)
      setMfrInput(data.override ?? '')
    } catch (e) {
      setError(String(e))
    } finally {
      setLoading(false)
    }
  }, [input])

  const save = useCallback(async () => {
    if (!result || !mfrInput.trim()) return
    setSaveStatus('saving')
    try {
      const r = await fetch(`${API_BASE}/api/debug/type/${result.type_code}/manufacturer`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ manufacturer: mfrInput.trim() }),
      })
      if (!r.ok) throw new Error(`HTTP ${r.status}`)
      setResult(prev => ({ ...prev, override: mfrInput.trim() }))
      setSaveStatus('ok')
    } catch (e) {
      setSaveStatus('error')
    }
  }, [result, mfrInput])

  const clear = useCallback(async () => {
    if (!result) return
    setSaveStatus('saving')
    try {
      const r = await fetch(`${API_BASE}/api/debug/type/${result.type_code}/manufacturer`, {
        method: 'DELETE',
      })
      if (!r.ok && r.status !== 404) throw new Error(`HTTP ${r.status}`)
      setResult(prev => ({ ...prev, override: null }))
      setMfrInput('')
      setSaveStatus('deleted')
    } catch (e) {
      setSaveStatus('error')
    }
  }, [result])

  return (
    <div className={styles.card}>
      <div className={styles.cardHeader}>
        <span className={styles.cardTitle}>Type code manufacturer assignment</span>
      </div>
      <div style={{ display: 'flex', gap: '0.6rem', marginBottom: '1.25rem', alignItems: 'center' }}>
        <input
          className={styles.icaoInput}
          placeholder="Type code (e.g. B38M)"
          value={input}
          onChange={e => setInput(e.target.value.toUpperCase().slice(0, 8))}
          onKeyDown={e => e.key === 'Enter' && lookup()}
          spellCheck={false}
        />
        <button className={styles.lookupBtn} onClick={lookup} disabled={loading}>
          {loading ? 'Looking up…' : 'Look up'}
        </button>
      </div>

      {error && <div className={styles.debugError}>{error}</div>}

      {result && (
        <div>
          <table className={styles.debugTable} style={{ marginBottom: '1rem' }}>
            <tbody>
              <tr>
                <td className={styles.debugFieldName}>Type code</td>
                <td><strong style={{ fontFamily: 'monospace' }}>{result.type_code}</strong></td>
              </tr>
              <tr>
                <td className={styles.debugFieldName}>Type name</td>
                <td>{result.type_name ?? <span className={styles.debugMissing}>—</span>}</td>
              </tr>
              <tr>
                <td className={styles.debugFieldName}>WTC</td>
                <td>{result.wtc ?? <span className={styles.debugMissing}>—</span>}</td>
              </tr>
              <tr>
                <td className={styles.debugFieldName}>Airframes seen</td>
                <td>{result.airframe_count}</td>
              </tr>
              <tr>
                <td className={styles.debugFieldName}>DB manufacturer</td>
                <td>{result.db_manufacturer ?? <span className={styles.debugMissing}>—</span>}</td>
              </tr>
              <tr>
                <td className={styles.debugFieldName}>Current override</td>
                <td>
                  {result.override
                    ? <><strong>{result.override}</strong> <span className={styles.debugApplyable}>(active)</span></>
                    : <span className={styles.debugMissing}>none</span>
                  }
                </td>
              </tr>
            </tbody>
          </table>

          <div style={{ display: 'flex', gap: '0.5rem', alignItems: 'center', flexWrap: 'wrap' }}>
            <input
              className={styles.icaoInput}
              style={{ width: 200 }}
              placeholder="Manufacturer name"
              value={mfrInput}
              onChange={e => setMfrInput(e.target.value)}
              onKeyDown={e => e.key === 'Enter' && save()}
            />
            <button className={styles.lookupBtn} onClick={save} disabled={saveStatus === 'saving' || !mfrInput.trim()}>
              Save override
            </button>
            {result.override && (
              <button className={styles.lookupBtn} onClick={clear} disabled={saveStatus === 'saving'}
                style={{ background: 'transparent', borderColor: '#f85149', color: '#f85149' }}>
                Clear override
              </button>
            )}
          </div>

          {saveStatus === 'ok'      && <div className={styles.debugOk} style={{ marginTop: '0.5rem' }}>Override saved.</div>}
          {saveStatus === 'deleted' && <div className={styles.debugOk} style={{ marginTop: '0.5rem' }}>Override cleared.</div>}
          {saveStatus === 'error'   && <div className={styles.debugError} style={{ marginTop: '0.5rem' }}>Save failed.</div>}
        </div>
      )}
    </div>
  )
}
