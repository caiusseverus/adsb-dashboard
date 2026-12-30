import { useState, useCallback, useRef } from 'react'
import styles from './StatusPage.module.css'
import BenchmarkPanel from './BenchmarkPanel'
import { responseError } from '../utils/serverError'
import { wakeName } from '../utils/typeCategory'
import { confirmAction } from '../utils/confirm'

const API_BASE = import.meta.env.PROD ? '' : 'http://localhost:8000'

/** Look into and correct the data of one aircraft or type. The server serves these routes only with DEBUG_TOOLS. */
export default function DebugToolsPage() {
  return <main className={styles.main}>
    <AircraftDebug />
    <TypeManufacturerDebug />
    <BenchmarkPanel />
  </main>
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
  { key: 'registry',     label: 'Recorded', overrideable: false },
]

function AircraftDebug() {
  const [input,    setInput]    = useState('')
  const [result,   setResult]   = useState(null)
  const [live,     setLive]     = useState(null)   // live in-memory state (pos QA)
  const [loading,  setLoading]  = useState(false)
  const [error,    setError]    = useState(null)
  const [override, setOverride] = useState(null)  // {field, value, status}
  const shown = useRef(null)  // the aircraft last looked up: a late answer for another is left out

  const lookup = useCallback(async () => {
    const icao = input.trim().toUpperCase()
    if (!/^[0-9A-F]{6}$/.test(icao)) {
      setError('Enter 6 characters, 0–9 and A–F.')
      return
    }
    if (loading) return
    shown.current = icao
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
      setError(`Could not look it up: ${e.message}.`)
    } finally {
      setLoading(false)
    }
  }, [input, loading])

  const applyOverride = useCallback(async (field, value) => {
    if (!result) return
    const { icao } = result
    const { label } = DEBUG_FIELDS.find(f => f.key === field)
    const current = extractField(result.registry, 'registry', field)
    if (!await confirmAction({
      title: `Change the stored ${label.toLowerCase()} of ${result.icao}?`,
      text: `Now: ${current ?? 'none'}\nNew: ${value}\n\nThis cannot be undone.`,
      action: 'Change',
    })) return
    const report = state => { if (shown.current === icao) setOverride({ field, value, ...state }) }
    report({ status: 'saving' })
    try {
      const r = await fetch(`${API_BASE}/api/debug/aircraft/${result.icao}/override`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ field, value: String(value) }),
      })
      if (!r.ok) throw new Error(await responseError(r))
      report({ status: 'ok' })
      // Refresh registry row
      const fresh = await fetch(`${API_BASE}/api/debug/aircraft/${result.icao}`)
      if (!fresh.ok) return
      const data = await fresh.json()
      if (shown.current === icao) setResult(data)
    } catch (e) {
      report({ status: 'error', msg: e.message })
    }
  }, [result])

  return (
    <div className={styles.card}>
      <div className={styles.cardHeader}>
        <span className={styles.cardTitle}>Compare aircraft data sources</span>
      </div>
      <div style={{ display: 'flex', gap: '0.6rem', marginBottom: '1.25rem', alignItems: 'center' }}>
        <input
          className={styles.icaoInput}
          placeholder="3C6444" aria-label="ICAO"
          value={input}
          onChange={e => setInput(e.target.value.toUpperCase().slice(0, 6))}
          onKeyDown={e => e.key === 'Enter' && lookup()}
          maxLength={6}
          spellCheck={false}
        />
        <button onClick={lookup} disabled={loading}>
          {loading ? 'Looking up…' : 'Look up'}
        </button>
      </div>

      {error && <div className={styles.debugError}>{error}</div>}

      {override?.status === 'ok' && (
        <div className={styles.debugOk}>
          Saved
        </div>
      )}
      {override?.status === 'error' && (
        <div className={styles.debugError}>Not saved: {override.msg}</div>
      )}

      {live && (
        <div style={{ marginBottom: '1.25rem' }}>
          <div className={styles.cardTitle} style={{ marginBottom: '0.5rem' }}>Live position state</div>
          <table className={styles.debugTable}>
            <tbody>
              {[
                ['Position source',     live.pos_source ?? '—'],
                ['Rejected positions', live.pos_rejected_count],
                ['Reliable odd',   live.pos_reliable_odd],
                ['Reliable even',  live.pos_reliable_even],
                ['Position confirmed',  String(live.pos_confident)],
                ['Global decode',     String(live.pos_global)],
                ['MLAT',           String(live.mlat)],
                ['MLAT source',    live.mlat_source ?? '—'],
                ['Position age',   live.last_pos_age != null ? `${live.last_pos_age} s` : '—'],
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
  const shown = useRef(null)  // the type last looked up: a late answer for another is left out

  const lookup = useCallback(async () => {
    const tc = input.trim().toUpperCase()
    if (!tc || loading) return
    shown.current = tc
    setLoading(true); setError(null); setResult(null); setSaveStatus(null)
    try {
      const r = await fetch(`${API_BASE}/api/debug/type/${tc}`)
      if (!r.ok) throw new Error(`HTTP ${r.status}`)
      const data = await r.json()
      setResult(data)
      setMfrInput(data.override ?? '')
    } catch (e) {
      setError(`Could not look it up: ${e.message}.`)
    } finally {
      setLoading(false)
    }
  }, [input, loading])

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
      if (shown.current !== result.type_code) return
      setResult(prev => ({ ...prev, override: mfrInput.trim() }))
      setSaveStatus('ok')
    } catch {
      if (shown.current === result.type_code) setSaveStatus('error')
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
      if (shown.current !== result.type_code) return
      setResult(prev => ({ ...prev, override: null }))
      setMfrInput('')
      setSaveStatus('deleted')
    } catch {
      if (shown.current === result.type_code) setSaveStatus('error')
    }
  }, [result])

  return (
    <div className={styles.card}>
      <div className={styles.cardHeader}>
        <span className={styles.cardTitle}>Set a type’s manufacturer</span>
      </div>
      <div style={{ display: 'flex', gap: '0.6rem', marginBottom: '1.25rem', alignItems: 'center' }}>
        <input
          className={styles.icaoInput}
          placeholder="B38M" aria-label="Type code"
          value={input}
          onChange={e => setInput(e.target.value.toUpperCase().slice(0, 8))}
          onKeyDown={e => e.key === 'Enter' && lookup()}
          spellCheck={false}
        />
        <button onClick={lookup} disabled={loading}>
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
                <td className={styles.debugFieldName}>Wake category</td>
                <td>{wakeName(result.wtc) ?? <span className={styles.debugMissing}>—</span>}</td>
              </tr>
              <tr>
                <td className={styles.debugFieldName}>Aircraft seen</td>
                <td>{result.airframe_count}</td>
              </tr>
              <tr>
                <td className={styles.debugFieldName}>Recorded manufacturer</td>
                <td>{result.db_manufacturer ?? <span className={styles.debugMissing}>—</span>}</td>
              </tr>
              <tr>
                <td className={styles.debugFieldName}>Set to</td>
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
              placeholder="Manufacturer name" aria-label="Manufacturer name"
              value={mfrInput}
              onChange={e => setMfrInput(e.target.value)}
              onKeyDown={e => e.key === 'Enter' && save()}
            />
            <button onClick={save} disabled={saveStatus === 'saving' || !mfrInput.trim()}>
              Save
            </button>
            {result.override && (
              <button onClick={clear} disabled={saveStatus === 'saving'}
                style={{ background: 'transparent', borderColor: '#f85149', color: '#f85149' }}>
                Clear
              </button>
            )}
          </div>

          {saveStatus === 'ok'      && <div className={styles.debugOk} style={{ marginTop: '0.5rem' }}>Saved</div>}
          {saveStatus === 'deleted' && <div className={styles.debugOk} style={{ marginTop: '0.5rem' }}>Cleared</div>}
          {saveStatus === 'error'   && <div className={styles.debugError} style={{ marginTop: '0.5rem' }}>Not saved. Try again.</div>}
        </div>
      )}
    </div>
  )
}
