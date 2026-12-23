import { useState, useEffect, useCallback } from 'react'
import { describeUnavailable } from '../utils/localise'
import styles from './SettingsPage.module.css'
import { fmtBytes } from '../utils/format'
import { requestJson } from '../utils/serverError'
import { readIcao, readLimit, readWhole } from '../utils/settingsInput'

const API_BASE = import.meta.env.PROD ? '' : 'http://localhost:8000'

const DATE_FMT = { day: 'numeric', month: 'short', year: 'numeric' }
function fmtTs(ts) {
  if (!ts) return '—'
  return new Date(ts * 1000).toLocaleDateString('en-GB', DATE_FMT)
}
function fmtTime(ts) {
  return new Date(ts * 1000).toLocaleString('en-GB', { ...DATE_FMT, hour: '2-digit', minute: '2-digit' })
}

// Reads settings from the server. data stays null until they are known, so that a form
// never shows defaults as if they were saved.
function useSettings(path) {
  const [data, setData] = useState(null)
  const [error, setError] = useState(null)
  const load = useCallback(async () => {
    setError(null)
    try {
      const fresh = await requestJson(API_BASE + path)
      setData(fresh)
      return fresh
    } catch (e) {
      setError(e.message)
      return null
    }
  }, [path])
  useEffect(() => { load() }, [load])
  return { data, setData, error, load }
}

function NotLoaded({ what, error, retry }) {
  if (!error) return <div className={styles.empty}>Loading…</div>
  return (
    <div className={styles.msgErr} role="alert">
      Could not load {what}: {error}. <button className={styles.addBtn} onClick={retry}>Retry</button>
    </div>
  )
}

function Message({ msg }) {
  return msg && <span className={msg.ok ? styles.msgOk : styles.msgErr} role={msg.ok ? 'status' : 'alert'}>{msg.text}</span>
}

const failed = (e, what = 'Not saved') => ({ ok: false, text: `${what}: ${e.message}` })

// A range that is saved on leaving the field or pressing Enter, and says so if it is not.
function RangeField({ label, value, onSave, disabled }) {
  const saved = value == null ? '' : String(value)
  const [text, setText] = useState(saved)
  const [msg, setMsg] = useState(null)
  useEffect(() => setText(saved), [saved])

  const save = async () => {
    if (text.trim() === saved) return setMsg(null)
    const { value: range, error } = readLimit(text)
    if (error) return setMsg({ ok: false, text: error })
    try {
      await onSave(range)
      setMsg({ ok: true, text: 'Saved' })
    } catch (e) {
      setMsg(failed(e))
    }
  }

  return (
    <div className={styles.rangeGroup}>
      <Message msg={msg} />
      <span className={styles.rangeLabel}>within</span>
      <input className={styles.rangeInput} inputMode="decimal" placeholder="any" aria-label={label}
        value={text} disabled={disabled} aria-invalid={msg?.ok === false}
        onChange={e => { setText(e.target.value); setMsg(null) }}
        onBlur={save} onKeyDown={e => e.key === 'Enter' && save()} />
      <span className={styles.rangeUnit}>nm</span>
    </div>
  )
}

// ---------------------------------------------------------------------------
// Alerts
// ---------------------------------------------------------------------------
const TRIGGERS = [
  ['Emergency squawk (7700, 7600, 7500)', 'notify_emergency'],
  ['ACAS advisory', 'notify_acas', 'acas_max_range_nm'],
  ['Military aircraft', 'notify_military', 'military_max_range_nm'],
  ['Interesting aircraft', 'notify_interesting', 'interesting_max_range_nm'],
]

function TriggerRow({ label, prefKey, rangeKey, prefs, save }) {
  const [busy, setBusy] = useState(false)
  const [msg, setMsg] = useState(null)
  const enabled = prefs[prefKey] === 'true'

  // The box shows what the server has, so a failed save leaves it as it was.
  const toggle = async () => {
    if (busy) return
    setBusy(true); setMsg(null)
    try {
      await save(prefKey, enabled ? 'false' : 'true')
      setMsg({ ok: true, text: 'Saved' })
    } catch (e) {
      setMsg(failed(e))
    } finally {
      setBusy(false)
    }
  }

  return (
    <div className={styles.triggerRow}>
      <label className={styles.toggle}>
        <input type="checkbox" checked={enabled} aria-busy={busy} onChange={toggle} />
        <span className={styles.toggleLabel}>{label}</span>
        {busy ? <span className={styles.saving}>Saving…</span> : <Message msg={msg} />}
      </label>
      {rangeKey && <RangeField label={`${label}: range in nm`} value={prefs[rangeKey]} disabled={!enabled}
        onSave={range => save(rangeKey, range == null ? '' : String(range))} />}
    </div>
  )
}

const CHANNELS = { ntfy: 'ntfy', email: 'Email' }

function Channels({ channels }) {
  const [sending, setSending] = useState(false)
  const [results, setResults] = useState([])
  const any = channels.ntfy || channels.email

  const test = async () => {
    setSending(true); setResults([])
    try {
      const answer = await requestJson(`${API_BASE}/api/notify/test`, 'POST', {})
      setResults(answer.results.map(({ channel, error }) => error
        ? { ok: false, text: `${CHANNELS[channel]} test not sent: ${error}` }
        : { ok: true, text: `${CHANNELS[channel]} test sent` }))
    } catch (e) {
      setResults([failed(e, 'Test not sent')])
    } finally {
      setSending(false)
    }
  }

  return (
    <>
      <div className={styles.channels}>
        {Object.entries(CHANNELS).map(([key, name]) => (
          <span key={key}>{name} <span className={channels[key] ? styles.badge : styles.badgeDim}>
            {channels[key] ? 'Set up' : 'Not set up'}</span></span>
        ))}
        {any && <button className={styles.addBtn} onClick={test} disabled={sending}>{sending ? 'Sending…' : 'Send test'}</button>}
        {results.map(msg => <Message key={msg.text} msg={msg} />)}
      </div>
      {!any && (
        <p className={styles.warning} role="status">
          <strong>No alerts are sent.</strong> Neither ntfy nor email is set up. Set <code>NTFY_URL</code> or{' '}
          <code>NOTIFY_EMAIL_TO</code> in the server’s <code>backend/.env</code>, or in <code>docker-compose.yml</code> with
          Docker, then restart the dashboard.
        </p>
      )}
    </>
  )
}

function AlertsSection() {
  const { data: prefs, setData, error, load } = useSettings('/api/notify/prefs')
  const save = async (key, value) => {
    await requestJson(`${API_BASE}/api/notify/prefs`, 'POST', { key, value })
    setData(old => ({ ...old, [key]: value }))
  }

  return (
    <section className={styles.card}>
      <div className={styles.cardHeader}><h2 className={styles.cardTitle}>Alerts</h2></div>
      {!prefs ? <NotLoaded what="the alert settings" error={error} retry={load} /> : <>
        <Channels channels={prefs.channels} />
        <p className={styles.hint}>
          With a range set, an aircraft that sends no position is not reported, except for an ACAS advisory.
        </p>
        <div className={styles.triggerList}>
          {TRIGGERS.map(([label, prefKey, rangeKey]) => (
            <TriggerRow key={prefKey} label={label} prefKey={prefKey} rangeKey={rangeKey} prefs={prefs} save={save} />
          ))}
        </div>
      </>}
    </section>
  )
}

// ---------------------------------------------------------------------------
// Watchlist section
// ---------------------------------------------------------------------------
function WatchlistSection() {
  const { data: list, error: loadError, load } = useSettings('/api/notify/watchlist')
  const [adding, setAdding]   = useState(false)
  const [newIcao, setNewIcao] = useState('')
  const [newRange, setNewRange] = useState('')
  const [msg, setMsg]         = useState(null)
  const [removed, setRemoved] = useState(null)

  const put = (icao, label, max_range_nm) =>
    requestJson(`${API_BASE}/api/notify/watchlist/${icao}`, 'POST', { label, max_range_nm })

  const add = async () => {
    const icao = readIcao(newIcao), range = readLimit(newRange)
    const error = icao.error ?? range.error
      ?? (list.some(ac => ac.icao === icao.value) ? `${icao.value} is already on the watchlist` : null)
    setMsg(error ? { ok: false, text: error } : null)
    if (error) return
    setAdding(true)
    try {
      await put(icao.value, null, range.value)
      setNewIcao(''); setNewRange(''); setRemoved(null)
      await load()
    } catch (e) {
      setMsg(failed(e, 'Not added'))
    } finally {
      setAdding(false)
    }
  }

  const remove = async ac => {
    setMsg(null)
    try {
      await requestJson(`${API_BASE}/api/notify/watchlist/${ac.icao}`, 'DELETE')
      setRemoved(ac)
      await load()
    } catch (e) {
      setMsg(failed(e, `${ac.icao} not removed`))
    }
  }

  const undo = async () => {
    try {
      await put(removed.icao, removed.label, removed.max_range_nm)
      setRemoved(null)
      await load()
    } catch (e) {
      setMsg(failed(e, `${removed.icao} not put back`))
    }
  }

  return (
    <section className={styles.card}>
      <div className={styles.cardHeader}>
        <h2 className={styles.cardTitle}>Watchlist</h2>
        {list && <span className={styles.count}>{list.length}</span>}
      </div>
      <p className={styles.hint}>Alerts when any of these aircraft is seen.</p>
      {!list || loadError ? <NotLoaded what="the watchlist" error={loadError} retry={load} /> : <>
        <div className={styles.addRow}>
          <label className={styles.field}>ICAO
            <input className={styles.icaoInput} value={newIcao} maxLength={6} spellCheck={false}
              onChange={e => { setNewIcao(e.target.value.toUpperCase()); setMsg(null) }}
              onKeyDown={e => e.key === 'Enter' && add()} />
          </label>
          <label className={styles.field}>Range (nm)
            <input className={styles.rangeInput} inputMode="decimal" placeholder="any" value={newRange}
              onChange={e => { setNewRange(e.target.value); setMsg(null) }}
              onKeyDown={e => e.key === 'Enter' && add()} />
          </label>
          <button className={styles.addBtn} onClick={add} disabled={adding}>{adding ? 'Adding…' : 'Add'}</button>
          <Message msg={msg} />
          {removed && <span className={styles.undo} role="status">{removed.icao} removed.{' '}
            <button className={styles.addBtn} onClick={undo}>Undo</button></span>}
        </div>

        {list.length === 0 ? (
          <div className={styles.empty}>No aircraft on the watchlist.</div>
        ) : (
          <table className={styles.table}>
            <thead>
              <tr>
                <th>ICAO</th>
                <th>Registration</th>
                <th>Type</th>
                <th>Operator</th>
                <th>Country</th>
                <th>Added</th>
                <th>Range limit</th>
                <th></th>
              </tr>
            </thead>
            <tbody>
              {list.map(ac => (
                <tr key={ac.icao}>
                  <td className={styles.icao}>{ac.icao}</td>
                  <td>{ac.registration ?? '—'}</td>
                  <td>{ac.type_code ?? '—'}</td>
                  <td className={styles.operator}>{ac.operator ?? '—'}</td>
                  <td>{ac.country ?? '—'}</td>
                  <td className={styles.muted}>{fmtTs(ac.added_ts)}</td>
                  <td><RangeField label={`${ac.icao}: range in nm`} value={ac.max_range_nm}
                    onSave={async range => { await put(ac.icao, ac.label, range); await load() }} /></td>
                  <td>
                    <button className={styles.removeBtn} aria-label={`Remove ${ac.icao}`} onClick={() => remove(ac)}>Remove</button>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </>}
    </section>
  )
}

// ---------------------------------------------------------------------------
// Backup section
// ---------------------------------------------------------------------------
function BackupSection() {
  const { data: saved, error: loadError, load } = useSettings('/api/status/backup')
  const [draft, setDraft]     = useState(null)   // { path, retain } while there are unsaved edits
  const [saving, setSaving]   = useState(false)
  const [running, setRunning] = useState(false)
  const [msg, setMsg]         = useState(null)

  const form = draft ?? { path: saved?.path ?? '', retain: String(saved?.retain ?? '') }
  const edit = change => { setDraft({ ...form, ...change }); setMsg(null) }

  const save = async () => {
    const { value: retain, error } = readWhole(form.retain, 0)
    if (error) return setMsg({ ok: false, text: `Backups to keep: ${error}` })
    setSaving(true); setMsg(null)
    try {
      await requestJson(`${API_BASE}/api/notify/backup`, 'PUT', { path: form.path.trim(), retain })
      const fresh = await load()
      setDraft(null)
      setMsg({ ok: true, text: fresh?.enabled === false ? 'Saved. Backups are off.' : 'Saved' })
    } catch (e) {
      setMsg(failed(e))
    } finally {
      setSaving(false)
    }
  }

  const runBackup = async () => {
    setRunning(true); setMsg(null)
    try {
      const { path } = await requestJson(`${API_BASE}/api/notify/backup`, 'POST')
      setMsg({ ok: true, text: `Backup saved to ${path}` })
    } catch (e) {
      setMsg(failed(e, 'Backup failed'))
    } finally {
      await load()
      setRunning(false)
    }
  }

  const failure = saved?.last_error
  const newest = saved?.files.length ? Math.max(...saved.files.map(f => f.ts)) : null

  return (
    <section className={styles.card}>
      <div className={styles.cardHeader}>
        <h2 className={styles.cardTitle}>Database backup</h2>
        {saved && <span className={saved.enabled ? styles.badge : styles.badgeDim}>{saved.enabled ? 'On' : 'Off'}</span>}
        {draft && <span className={styles.unsaved}>Unsaved changes</span>}
      </div>
      {!saved || loadError ? <NotLoaded what="the backup settings" error={loadError} retry={load} /> : <>
        <p className={styles.hint}>
          Backs up every night at midnight, server time. Leave the folder blank to turn off. 0 backups to keep means all.
        </p>
        <div className={styles.backupForm}>
          <label className={styles.field}>Backup folder on the server
            <input className={styles.pathInput} placeholder="/mnt/usb/adsb-backups" spellCheck={false}
              value={form.path} onChange={e => edit({ path: e.target.value })} />
          </label>
          <label className={styles.field}>Backups to keep
            <input className={styles.rangeInput} inputMode="numeric"
              value={form.retain} onChange={e => edit({ retain: e.target.value })} />
          </label>
          <button className={styles.saveBtn} onClick={save} disabled={saving || !draft}>{saving ? 'Saving…' : 'Save'}</button>
          {saved.enabled && (
            <button className={styles.backupBtn} onClick={runBackup} disabled={running || !!draft}>
              {running ? 'Backing up…' : 'Back up now'}
            </button>
          )}
        </div>
        <Message msg={msg} />
        {saved.enabled && failure && msg?.ok !== false && (
          <p className={styles.msgErr} role="alert">
            Last backup failed, {fmtTime(failure.ts)}: {failure.reason}.{newest && ` Last good backup: ${fmtTime(newest)}.`}
          </p>
        )}
        {saved.enabled && !failure && newest && <p className={styles.hint}>Last backup: {fmtTime(newest)}</p>}
        {saved.enabled && (saved.files.length === 0 ? (
          <div className={styles.empty}>No backups yet.</div>
        ) : (
          <table className={styles.table}>
            <thead><tr><th>File</th><th className={styles.num}>Size</th></tr></thead>
            <tbody>
              {saved.files.map(f => (
                <tr key={f.name}>
                  <td>{f.name}</td>
                  <td className={styles.num}>{fmtBytes(f.size_bytes)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        ))}
      </>}
    </section>
  )
}

// ---------------------------------------------------------------------------
// Merge split visits
// ---------------------------------------------------------------------------
function MergeSection() {
  const [gap, setGap] = useState('10')
  const [running, setRunning] = useState(false)
  const [msg, setMsg] = useState(null)

  const run = async () => {
    const { value: minutes, error } = readWhole(gap, 1, 60)
    setMsg(error ? { ok: false, text: error } : null)
    if (error || !window.confirm(`Merge visits less than ${minutes} minutes apart?\n\nThis cannot be undone.`)) return
    setRunning(true)
    try {
      const { merged } = await requestJson(`${API_BASE}/api/history/visits/cleanup?max_gap_mins=${minutes}`, 'POST')
      setMsg({ ok: true, text: merged ? `${merged.toLocaleString()} visit${merged === 1 ? '' : 's'} merged` : 'No visits to merge' })
    } catch (e) {
      setMsg(failed(e, 'Merge failed'))
    } finally {
      setRunning(false)
    }
  }

  return (
    <section className={styles.card}>
      <div className={styles.cardHeader}><h2 className={styles.cardTitle}>Merge split visits</h2></div>
      <p className={styles.hint}>
        Joins visits by the same aircraft when the gap between them is short and their callsigns match or one has none.
      </p>
      <div className={styles.addRow}>
        <label className={styles.field}>Longest gap (minutes)
          <input className={styles.rangeInput} inputMode="numeric" value={gap}
            onChange={e => { setGap(e.target.value); setMsg(null) }} />
        </label>
        <button className={styles.saveBtn} onClick={run} disabled={running}>{running ? 'Merging…' : 'Merge visits'}</button>
        <Message msg={msg} />
      </div>
    </section>
  )
}

// ---------------------------------------------------------------------------
// Cast section
// ---------------------------------------------------------------------------
const MATCH_TYPE_LABELS = {
  icao:        'Specific ICAO',
  military:    'Military aircraft',
  watchlist:   'Watchlist aircraft',
  interesting: 'Interesting aircraft',
  emergency:   'Emergency squawk',
  any:         'Any aircraft',
}
const MATCH_TYPES = Object.keys(MATCH_TYPE_LABELS)

const NEW_RULE = { match_type: 'military', match_value: '', max_range_nm: '', max_altitude_ft: '' }

function CastRulesManager({ selectSt }) {
  const { data, error: loadError, load: loadRules } = useSettings('/api/cast/rules')
  const rules = data?.rules
  const [newRule,   setNewRule]   = useState(NEW_RULE)
  const [addingRule, setAddingRule] = useState(false)
  const [msg,       setMsg]       = useState(null)
  const [removed,   setRemoved]   = useState(null)

  const addRule = async () => {
    const icao = newRule.match_type === 'icao' ? readIcao(newRule.match_value) : { value: null }
    const range = readLimit(newRule.max_range_nm), altitude = readLimit(newRule.max_altitude_ft, 'height')
    const error = icao.error ?? range.error ?? altitude.error
    setMsg(error ? { ok: false, text: error } : null)
    if (error) return
    setAddingRule(true)
    try {
      await requestJson(`${API_BASE}/api/cast/rules`, 'POST', {
        match_type: newRule.match_type, match_value: icao.value,
        max_range_nm: range.value, max_altitude_ft: altitude.value,
      })
      setNewRule(NEW_RULE); setRemoved(null)
      await loadRules()
    } catch (e) {
      setMsg(failed(e, 'Not added'))
    } finally {
      setAddingRule(false)
    }
  }

  const change = async (rule, what, action) => {
    setMsg(null)
    try {
      await action()
      await loadRules()
    } catch (e) {
      setMsg(failed(e, what))
    }
  }

  const toggleRule = rule => change(rule, 'Not saved', () =>
    requestJson(`${API_BASE}/api/cast/rules/${rule.id}`, 'PUT', { ...rule, enabled: !rule.enabled }))

  const deleteRule = rule => change(rule, 'Not removed', async () => {
    await requestJson(`${API_BASE}/api/cast/rules/${rule.id}`, 'DELETE')
    setRemoved(rule)
  })

  const undo = () => change(removed, 'Not put back', async () => {
    const { id } = await requestJson(`${API_BASE}/api/cast/rules`, 'POST', removed)
    setRemoved(null)
    // A new rule starts switched on.
    if (!removed.enabled) await requestJson(`${API_BASE}/api/cast/rules/${id}`, 'PUT', { ...removed, enabled: false })
  })

  if (!rules || loadError) return <NotLoaded what="the Chromecast rules" error={loadError} retry={loadRules} />

  return (
    <>
      <div className={styles.cardHeader}
        style={{ borderTop: '1px solid #21262d', paddingTop: '0.75rem', marginTop: '0.25rem' }}>
        <span className={styles.cardTitle}>Cast rules</span>
        <span className={styles.count}>{rules.length}</span>
      </div>
      <p className={styles.hint}>
        Aircraft matching any enabled rule will trigger a cast. Leave range blank to match at any distance.
      </p>

      <div className={styles.addRow}>
        <select style={selectSt}
          value={newRule.match_type}
          onChange={e => setNewRule(r => ({ ...r, match_type: e.target.value, match_value: '' }))}
        >
          {MATCH_TYPES.map(t => <option key={t} value={t}>{MATCH_TYPE_LABELS[t]}</option>)}
        </select>
        {newRule.match_type === 'icao' && (
          <input className={styles.icaoInput}
            placeholder="ICAO" aria-label="ICAO"
            value={newRule.match_value}
            onChange={e => setNewRule(r => ({ ...r, match_value: e.target.value.toUpperCase().slice(0, 6) }))}
            maxLength={6} spellCheck={false}
          />
        )}
        <span className={styles.rangeLabel}>within</span>
        <input inputMode="decimal" className={styles.rangeInput}
          placeholder="any" aria-label="Range in nm"
          value={newRule.max_range_nm}
          onChange={e => setNewRule(r => ({ ...r, max_range_nm: e.target.value }))}
        />
        <span className={styles.rangeUnit}>nm</span>
        <span className={styles.rangeLabel}>below</span>
        <input inputMode="numeric" className={styles.rangeInput}
          placeholder="any" aria-label="Height in feet"
          value={newRule.max_altitude_ft}
          onChange={e => setNewRule(r => ({ ...r, max_altitude_ft: e.target.value }))}
        />
        <span className={styles.rangeUnit}>ft</span>
        <button className={styles.addBtn} onClick={addRule} disabled={addingRule}>
          {addingRule ? 'Adding…' : 'Add rule'}
        </button>
        <Message msg={msg} />
        {removed && <span className={styles.undo} role="status">Rule removed. <button className={styles.addBtn} onClick={undo}>Undo</button></span>}
      </div>

      {rules.length === 0 ? (
        <div className={styles.empty}>No cast rules configured.</div>
      ) : (
        <table className={styles.table}>
          <thead>
            <tr>
              <th>Match</th>
              <th>Value</th>
              <th className={styles.num}>Max range</th>
              <th className={styles.num}>Max alt</th>
              <th>On</th>
              <th></th>
            </tr>
          </thead>
          <tbody>
            {rules.map(rule => (
              <tr key={rule.id}>
                <td>{MATCH_TYPE_LABELS[rule.match_type] ?? rule.match_type}</td>
                <td className={styles.icao}>{rule.match_value || '—'}</td>
                <td className={styles.num}>{rule.max_range_nm != null ? `${rule.max_range_nm} nm` : 'any'}</td>
                <td className={styles.num}>{rule.max_altitude_ft != null ? `${rule.max_altitude_ft.toLocaleString()} ft` : 'any'}</td>
                <td>
                  <label className={styles.toggle}>
                    <input type="checkbox" checked={!!rule.enabled} aria-label="Rule on" onChange={() => toggleRule(rule)} />
                  </label>
                </td>
                <td>
                  <button className={styles.removeBtn} onClick={() => deleteRule(rule)}>Remove</button>
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </>
  )
}

function CastSection() {
  const { data: saved, setData: setSaved, error: loadError, load } = useSettings('/api/cast/config')
  const [draft, setDraft] = useState(null)   // unsaved edits
  const cfg = { ...saved, ...draft }
  const setCfg = change => { setDraft(old => change({ ...saved, ...old })); setCfgMsg(null) }
  const [devices,   setDevices]   = useState([])
  const [scanning,  setScanning]  = useState(false)
  const [cfgSaving, setCfgSaving] = useState(false)
  const [cfgMsg,    setCfgMsg]    = useState(null)

  const scan = async () => {
    setScanning(true)
    try {
      const r = await fetch(`${API_BASE}/api/cast/devices`)
      const d = r.ok ? await r.json() : { devices: [] }
      setDevices(d.devices || [])
    } finally {
      setScanning(false)
    }
  }

  const saveConfig = async () => {
    const seconds = readWhole(cfg.display_seconds, 5), minutes = readWhole(cfg.cooldown_minutes, 1)
    if (seconds.error) return setCfgMsg({ ok: false, text: `Display for: ${seconds.error}` })
    if (minutes.error) return setCfgMsg({ ok: false, text: `Cooldown: ${minutes.error}` })
    setCfgSaving(true); setCfgMsg(null)
    try {
      const next = { ...cfg, display_seconds: seconds.value, cooldown_minutes: minutes.value }
      await requestJson(`${API_BASE}/api/cast/config`, 'PUT', next)
      setSaved(next)
      setDraft(null)
      setCfgMsg({ ok: true, text: 'Saved' })
    } catch (e) {
      setCfgMsg(failed(e))
    } finally {
      setCfgSaving(false)
    }
  }

  const inputSt  = { background: '#0b0c10', border: '1px solid #30363d', borderRadius: 6, color: '#c9d1d9', fontSize: '0.82rem', padding: '0.35rem 0.6rem' }
  const selectSt = { ...inputSt, cursor: 'pointer' }

  return (
    <div className={styles.card}>
      <div className={styles.cardHeader}>
        <span className={styles.cardTitle}>Chromecast display</span>
        {cfgSaving ? <span className={styles.saving}>Saving…</span>
          : draft && <span className={styles.unsaved}>Unsaved changes</span>}
      </div>
      <p className={styles.hint}>
        Cast an aircraft photo and details to a Chromecast when a rule matches.
        The backend must be reachable by the Chromecast at the LAN URL configured below.
      </p>

      {/* Config fields */}
      {!saved ? <NotLoaded what="the Chromecast settings" error={loadError} retry={load} /> : <div style={{ display: 'flex', flexDirection: 'column', gap: '0.65rem', marginBottom: '1rem' }}>

        <div style={{ display: 'flex', alignItems: 'center', gap: '0.5rem', flexWrap: 'wrap' }}>
          <label className={styles.fieldLabel} style={{ minWidth: 120 }}>Device</label>
          {devices.length > 0 ? (
            <select style={{ ...selectSt, minWidth: 200 }}
              value={cfg.device_name}
              onChange={e => setCfg(c => ({ ...c, device_name: e.target.value }))}
            >
              <option value="">— select device —</option>
              {devices.map(d => <option key={d} value={d}>{d}</option>)}
            </select>
          ) : (
            <input style={{ ...inputSt, minWidth: 200 }}
              placeholder="e.g. Living Room TV"
              value={cfg.device_name}
              onChange={e => setCfg(c => ({ ...c, device_name: e.target.value }))}
            />
          )}
          <button className={styles.addBtn} onClick={scan} disabled={scanning}>
            {scanning ? 'Scanning…' : 'Scan LAN'}
          </button>
          {devices.length > 0 && (
            <span className={styles.saving}>{devices.length} device{devices.length !== 1 ? 's' : ''} found</span>
          )}
        </div>

        <div style={{ display: 'flex', alignItems: 'center', gap: '0.5rem', flexWrap: 'wrap' }}>
          <label className={styles.fieldLabel} style={{ minWidth: 120 }}>Backend LAN URL</label>
          <input style={{ ...inputSt, minWidth: 260 }}
            placeholder="http://192.168.1.x:8000"
            value={cfg.lan_url}
            onChange={e => setCfg(c => ({ ...c, lan_url: e.target.value }))}
          />
        </div>

        <div style={{ display: 'flex', alignItems: 'center', gap: '1.5rem', flexWrap: 'wrap' }}>
          <div style={{ display: 'flex', alignItems: 'center', gap: '0.5rem' }}>
            <label className={styles.rangeLabel}>Display for</label>
            <input type="number" className={styles.rangeInput} min={5} step={5}
              value={cfg.display_seconds}
              onChange={e => setCfg(c => ({ ...c, display_seconds: e.target.value }))}
            />
            <span className={styles.rangeUnit}>seconds</span>
          </div>
          <div style={{ display: 'flex', alignItems: 'center', gap: '0.5rem' }}>
            <label className={styles.rangeLabel}>Cooldown</label>
            <input type="number" className={styles.rangeInput} min={1} step={1}
              value={cfg.cooldown_minutes}
              onChange={e => setCfg(c => ({ ...c, cooldown_minutes: e.target.value }))}
            />
            <span className={styles.rangeUnit}>min / aircraft</span>
          </div>
        </div>

        <div style={{ display: 'flex', alignItems: 'center', gap: '0.5rem', flexWrap: 'wrap' }}>
          <label className={styles.rangeLabel} style={{ minWidth: 120 }}>Active hours</label>
          <input type="time" style={{ ...inputSt, width: 110 }}
            value={cfg.active_hours_start}
            onChange={e => setCfg(c => ({ ...c, active_hours_start: e.target.value }))}
          />
          <span className={styles.rangeUnit}>to</span>
          <input type="time" style={{ ...inputSt, width: 110 }}
            value={cfg.active_hours_end}
            onChange={e => setCfg(c => ({ ...c, active_hours_end: e.target.value }))}
          />
          <span className={styles.rangeUnit}>(blank = always active)</span>
        </div>

        <div style={{ display: 'flex', alignItems: 'center', gap: '0.75rem' }}>
          <button className={styles.saveBtn} onClick={saveConfig} disabled={cfgSaving || !draft}>
            Save
          </button>
          <Message msg={cfgMsg} />
        </div>
      </div>}

      <CastRulesManager selectSt={selectSt} />
    </div>
  )
}

// ---------------------------------------------------------------------------
// Page root
// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// Aircraft location
// ---------------------------------------------------------------------------
function LocationSection({ onChange }) {
  const { data: mode, setData, error, load } = useSettings('/api/localise/mode')
  const [busy, setBusy] = useState(false)
  const [msg, setMsg] = useState(null)

  const toggle = async () => {
    if (busy) return
    setBusy(true); setMsg(null)
    try {
      const saved = await requestJson(`${API_BASE}/api/localise/mode`, 'PUT', { enabled: !mode.enabled })
      setData(saved)
      onChange(saved.enabled)
      setMsg({ ok: true, text: 'Saved' })
    } catch (e) {
      setMsg(failed(e))
    } finally {
      setBusy(false)
    }
  }

  return (
    <section className={styles.card}>
      <div className={styles.cardHeader}><h2 className={styles.cardTitle}>Aircraft location</h2></div>
      <p className={styles.hint}>
        Estimates where aircraft without ADS-B are, from their replies to radars. Uses more processor time.
        The results are under Radar, Located aircraft.
      </p>
      {!mode ? <NotLoaded what="the aircraft location setting" error={error} retry={load} /> : <>
        <div className={styles.triggerRow}>
          <label className={styles.toggle}>
            <input type="checkbox" checked={mode.enabled} aria-busy={busy} onChange={toggle} />
            <span className={styles.toggleLabel}>Locate aircraft without ADS-B</span>
          </label>
          <Message msg={msg} />
        </div>
        {mode.enabled && mode.reason && <p className={styles.hint} role="status">{describeUnavailable(mode.reason)}</p>}
      </>}
    </section>
  )
}

export default function SettingsPage({ onLocalise }) {
  return (
    <main className={styles.main}>
      <AlertsSection />
      <WatchlistSection />
      <CastSection />
      <LocationSection onChange={onLocalise} />
      <BackupSection />
      <MergeSection />
    </main>
  )
}
