import { useState, useEffect } from 'react'
import { describeUnavailable } from '../utils/localise'
import styles from './SettingsPage.module.css'
import { Message, NotLoaded, failed, useSettings, useUnsaved } from '../components/settingsParts'
import { fmtBytes, fmtDate, fmtDateTime } from '../utils/format'
import { requestJson } from '../utils/serverError'
import { readIcao, readLimit, readWhole } from '../utils/settingsInput'
import { confirmAction } from '../utils/confirm'
import { haversineNm } from '../utils/geo'
import { parsePosition } from '../utils/radarList'
import DataTable from '../components/DataTable'
import ServerSettings from '../components/ServerSettings'
import { LOOK, changeLook } from '../utils/theme'
import UpdatesSection from '../components/UpdatesSection'
import { ALERT_FIELDS, MLAT_FIELDS, MORE_GROUPS, RECEIVER_FIELDS } from '../utils/serverSettings'

const API_BASE = import.meta.env.PROD ? '' : 'http://localhost:8000'

// A range with its own Save button, there while the text differs from what is saved.
function RangeField({ label, value, onSave, disabled }) {
  const saved = value == null ? '' : String(value)
  const [text, setText] = useState(saved)
  const [msg, setMsg] = useState(null)
  const [saving, setSaving] = useState(false)
  useEffect(() => setText(saved), [saved])
  const edited = text.trim() !== saved
  useUnsaved(edited, 'range')

  const save = async event => {
    event.preventDefault()
    if (!edited || saving) return
    const { value: range, error } = readLimit(text)
    if (error) return setMsg({ ok: false, text: error })
    setSaving(true)
    try {
      await onSave(range)
      setMsg({ ok: true, text: 'Saved' })
    } catch (e) {
      setMsg(failed(e))
    } finally {
      setSaving(false)
    }
  }

  return (
    <form className={styles.rangeGroup} onSubmit={save}>
      <span className={styles.rangeLabel}>within</span>
      <input className={styles.rangeInput} inputMode="decimal" placeholder="any" aria-label={label}
        value={text} disabled={disabled} readOnly={saving} aria-invalid={msg?.ok === false}
        onChange={e => { setText(e.target.value); setMsg(null) }} />
      <span className={styles.rangeUnit}>nm</span>
      {edited && <button type="submit" data-kind="primary" disabled={saving}>{saving ? 'Saving…' : 'Save'}</button>}
      <Message msg={msg} />
    </form>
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
      <label>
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
        {any && <button onClick={test} disabled={sending}>{sending ? 'Sending…' : 'Send test'}</button>}
        {results.map(msg => <Message key={msg.text} msg={msg} />)}
      </div>
      {!any && (
        <p className={styles.warning} role="status">
          <strong>No alerts are sent.</strong> Set up ntfy or email below.
        </p>
      )}
    </>
  )
}

function AlertsSection({ server }) {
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
        <details>
          <summary>Where alerts are sent</summary>
          <ServerSettings server={server} fields={ALERT_FIELDS} onSaved={load} />
        </details>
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
        <form className={styles.form} onSubmit={event => { event.preventDefault(); add() }}>
          <label className={styles.field}>ICAO
            <input className={styles.icaoInput} value={newIcao} maxLength={6} spellCheck={false}
              onChange={e => { setNewIcao(e.target.value.toUpperCase()); setMsg(null) }} />
          </label>
          <label className={styles.field}>Range (nm)
            <input className={styles.rangeInput} inputMode="decimal" placeholder="any" value={newRange}
              onChange={e => { setNewRange(e.target.value); setMsg(null) }} />
          </label>
          <button type="submit" disabled={adding}>{adding ? 'Adding…' : 'Add'}</button>
          <Message msg={msg} />
          {removed && <span className={styles.undo} role="status">{removed.icao} removed.{' '}
            <button type="button" onClick={undo}>Undo</button></span>}
        </form>

        {list.length === 0 ? (
          <div className={styles.empty}>No aircraft on the watchlist.</div>
        ) : (
          <DataTable label="Watchlist" rows={list} rowKey={ac => ac.icao} columns={[
            { key: 'icao', label: 'ICAO', value: ac => ac.icao, cell: ac => <span className={styles.icao}>{ac.icao}</span> },
            { key: 'registration', label: 'Registration', value: ac => ac.registration },
            { key: 'type', label: 'Type', value: ac => ac.type_code },
            { key: 'operator', label: 'Operator', value: ac => ac.operator },
            { key: 'country', label: 'Country', value: ac => ac.country },
            { key: 'added', label: 'Added', value: ac => ac.added_ts, cell: ac => fmtDate(ac.added_ts) },
            { key: 'range', label: 'Range limit', cell: ac => <RangeField label={`${ac.icao}: range in nm`} value={ac.max_range_nm}
              onSave={async range => { await put(ac.icao, ac.label, range); await load() }} /> },
            { key: 'remove', label: '', cell: ac =>
              <button data-kind="danger" aria-label={`Remove ${ac.icao}`} onClick={() => remove(ac)}>Remove</button> },
          ]} />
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
  useUnsaved(!!draft, 'backup settings')

  const form = draft ?? { path: saved?.path ?? '', retain: String(saved?.retain ?? '') }
  const edit = change => { setDraft({ ...form, ...change }); setMsg(null) }

  const save = async event => {
    event.preventDefault()
    const { value: retain, error } = readWhole(form.retain, 0)
    if (error) return setMsg({ ok: false, text: `Backups to keep: ${error}` })
    setSaving(true); setMsg(null)
    try {
      await requestJson(`${API_BASE}/api/notify/backup`, 'PUT', { path: form.path.trim(), retain })
      const fresh = await load()
      setDraft(now => now === draft ? null : now)   // edits made meanwhile stay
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
          The copy is made slowly to spare the network: about two minutes for each GB.
        </p>
        <form className={styles.form} onSubmit={save}>
          <label className={styles.field}>Backup folder on the server
            <input className={styles.pathInput} placeholder="/mnt/usb/adsb-backups" spellCheck={false}
              value={form.path} onChange={e => edit({ path: e.target.value })} />
          </label>
          <label className={styles.field}>Backups to keep
            <input className={styles.rangeInput} inputMode="numeric"
              value={form.retain} onChange={e => edit({ retain: e.target.value })} />
          </label>
          <button type="submit" data-kind="primary" disabled={saving || !draft}>{saving ? 'Saving…' : 'Save'}</button>
          {saved.enabled && (
            <button type="button" onClick={runBackup} disabled={running || !!draft}>
              {running ? 'Backing up…' : 'Back up now'}
            </button>
          )}
        </form>
        <Message msg={msg} />
        {saved.enabled && failure && msg?.ok !== false && (
          <p className={styles.msgErr} role="alert">
            Last backup failed, {fmtDateTime(failure.ts)}: {failure.reason}.{newest && ` Last good backup: ${fmtDateTime(newest)}.`}
          </p>
        )}
        {saved.enabled && !failure && newest && <p className={styles.hint}>Last backup: {fmtDateTime(newest)}</p>}
        {saved.enabled && (saved.files.length === 0 ? (
          <div className={styles.empty}>No backups yet.</div>
        ) : (
          <DataTable label="Backups" rows={saved.files} rowKey={f => f.name} columns={[
            { key: 'name', label: 'File', value: f => f.name },
            { key: 'size', label: 'Size', num: true, value: f => f.size_bytes, cell: f => fmtBytes(f.size_bytes) },
          ]} />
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
    if (error || !await confirmAction({
      title: `Merge visits less than ${minutes} minutes apart?`, text: 'This cannot be undone.', action: 'Merge visits',
    })) return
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
      <div className={styles.form}>
        <label className={styles.field}>Longest gap (minutes)
          <input className={styles.rangeInput} inputMode="numeric" value={gap}
            onChange={e => { setGap(e.target.value); setMsg(null) }} />
        </label>
        <button onClick={run} disabled={running}>{running ? 'Merging…' : 'Merge visits'}</button>
        <Message msg={msg} />
      </div>
    </section>
  )
}

// ---------------------------------------------------------------------------
// Cast section
// ---------------------------------------------------------------------------
const MATCH_TYPE_LABELS = {
  icao:        'One aircraft (ICAO)',
  military:    'Military aircraft',
  watchlist:   'Watchlist aircraft',
  interesting: 'Interesting aircraft',
  emergency:   'Emergency squawk',
  any:         'Any aircraft',
}
const MATCH_TYPES = Object.keys(MATCH_TYPE_LABELS)

const NEW_RULE = { match_type: 'military', match_value: '', max_range_nm: '', max_altitude_ft: '' }

function CastRules({ onRules }) {
  const { data, error: loadError, load: loadRules } = useSettings('/api/cast/rules')
  const rules = data?.rules
  useEffect(() => { if (rules) onRules(rules) }, [rules, onRules])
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

  const edit = change => { setNewRule(rule => ({ ...rule, ...change })); setMsg(null) }
  return (
    <>
      <div className={styles.subHeader}>
        <h3 className={styles.cardTitle}>Show on Chromecast when</h3>
        <span className={styles.count}>{rules.length}</span>
      </div>

      <form className={styles.form} onSubmit={event => { event.preventDefault(); addRule() }}>
        <label className={styles.field}>Aircraft
          <select value={newRule.match_type} onChange={e => edit({ match_type: e.target.value, match_value: '' })}>
            {MATCH_TYPES.map(t => <option key={t} value={t}>{MATCH_TYPE_LABELS[t]}</option>)}
          </select>
        </label>
        {newRule.match_type === 'icao' && (
          <label className={styles.field}>ICAO
            <input className={styles.icaoInput} value={newRule.match_value} maxLength={6} spellCheck={false}
              onChange={e => edit({ match_value: e.target.value.toUpperCase() })} />
          </label>
        )}
        <label className={styles.field}>Within (nm)
          <input inputMode="decimal" className={styles.rangeInput} placeholder="any" value={newRule.max_range_nm}
            onChange={e => edit({ max_range_nm: e.target.value })} />
        </label>
        <label className={styles.field}>Below (ft)
          <input inputMode="numeric" className={styles.rangeInput} placeholder="any" value={newRule.max_altitude_ft}
            onChange={e => edit({ max_altitude_ft: e.target.value })} />
        </label>
        <button type="submit" disabled={addingRule}>{addingRule ? 'Adding…' : 'Add rule'}</button>
        <Message msg={msg} />
        {removed && <span className={styles.undo} role="status">Rule removed. <button type="button" onClick={undo}>Undo</button></span>}
      </form>

      {rules.length === 0 ? <div className={styles.empty}>No rules yet.</div> : (
        <DataTable label="Chromecast rules" rows={rules} rowKey={rule => rule.id} columns={[
          { key: 'match', label: 'Aircraft', cell: rule => MATCH_TYPE_LABELS[rule.match_type] ?? rule.match_type },
          { key: 'icao', label: 'ICAO', cell: rule => rule.match_value || '—' },
          { key: 'range', label: 'Within', num: true, cell: rule => rule.max_range_nm != null ? `${rule.max_range_nm} nm` : 'any' },
          { key: 'altitude', label: 'Below', num: true, cell: rule => rule.max_altitude_ft != null ? `${rule.max_altitude_ft.toLocaleString()} ft` : 'any' },
          { key: 'on', label: 'On', cell: rule => <label><input type="checkbox" checked={!!rule.enabled} aria-label="Rule on" onChange={() => toggleRule(rule)} /></label> },
          { key: 'remove', label: '', cell: rule => <button data-kind="danger" onClick={() => deleteRule(rule)}>Remove</button> },
        ]} />
      )}
    </>
  )
}

// This page's own address, unless only this computer can use it.
const HERE = /^(localhost|127\.|\[::1\])/.test(window.location.hostname) ? null : window.location.origin

function CastSection() {
  const { data: saved, setData: setSaved, error: loadError, load } = useSettings('/api/cast/config')
  const [draft, setDraft] = useState(null)   // unsaved edits
  useUnsaved(!!draft, 'Chromecast settings')
  const cfg = { ...saved, ...draft }
  const setCfg = change => { setDraft(old => change({ ...saved, ...old })); setCfgMsg(null) }
  const [devices,   setDevices]   = useState(null)   // null until looked for
  const [scanning,  setScanning]  = useState(false)
  const [cfgSaving, setCfgSaving] = useState(false)
  const [cfgMsg,    setCfgMsg]    = useState(null)
  const [testing,   setTesting]   = useState(false)
  const [rules,     setRules]     = useState(null)

  const scan = async () => {
    setScanning(true); setCfgMsg(null)
    try {
      setDevices((await requestJson(`${API_BASE}/api/cast/devices`)).devices ?? [])
    } catch (e) {
      setCfgMsg(failed(e, 'Could not look for devices'))
    } finally {
      setScanning(false)
    }
  }

  const test = async () => {
    setTesting(true); setCfgMsg(null)
    try {
      const { device } = await requestJson(`${API_BASE}/api/cast/test`, 'POST')
      setCfgMsg({ ok: true, text: `Test picture shown on ${device}` })
    } catch (e) {
      setCfgMsg(failed(e, 'Test not shown'))
    } finally {
      setTesting(false)
    }
  }

  const saveConfig = async event => {
    event.preventDefault()
    const seconds = readWhole(cfg.display_seconds, 5), minutes = readWhole(cfg.cooldown_minutes, 1)
    if (seconds.error) return setCfgMsg({ ok: false, text: `Show each aircraft for: ${seconds.error}` })
    if (minutes.error) return setCfgMsg({ ok: false, text: `Show it again after: ${minutes.error}` })
    setCfgSaving(true); setCfgMsg(null)
    try {
      const next = { ...cfg, display_seconds: seconds.value, cooldown_minutes: minutes.value }
      await requestJson(`${API_BASE}/api/cast/config`, 'PUT', next)
      setSaved(next)
      setDraft(now => now === draft ? null : now)
      setCfgMsg({ ok: true, text: 'Saved' })
    } catch (e) {
      setCfgMsg(failed(e))
    } finally {
      setCfgSaving(false)
    }
  }

  // Why nothing is shown with the saved settings, or null if it can be.
  const off = !saved || !rules ? undefined
    : !saved.device_name ? 'no device chosen'
    : !saved.lan_url ? 'no dashboard address'
    : !rules.some(rule => rule.enabled) ? 'no rule switched on' : null

  const field = name => ({ value: cfg[name] ?? '', onChange: e => setCfg(c => ({ ...c, [name]: e.target.value })) })

  return (
    <section className={styles.card}>
      <div className={styles.cardHeader}>
        <h2 className={styles.cardTitle}>Chromecast</h2>
        {off !== undefined && <span className={off ? styles.badgeDim : styles.badge}>{off ? `Off: ${off}` : 'On'}</span>}
        {draft && <span className={styles.unsaved}>Unsaved changes</span>}
      </div>
      <p className={styles.hint}>Shows the photo and details of matching aircraft on a TV.</p>

      {!saved ? <NotLoaded what="the Chromecast settings" error={loadError} retry={load} /> : (
        <form className={styles.form} onSubmit={saveConfig}>
          <label className={styles.field}>Device
            {devices?.length ? (
              <select {...field('device_name')}>
                <option value="">Choose a device</option>
                {cfg.device_name && !devices.includes(cfg.device_name) && <option>{cfg.device_name}</option>}
                {devices.map(d => <option key={d} value={d}>{d}</option>)}
              </select>
            ) : <input placeholder="Living Room TV" {...field('device_name')} />}
          </label>
          <button type="button" onClick={scan} disabled={scanning}>{scanning ? 'Looking…' : 'Find devices'}</button>
          {devices && !scanning && <span className={styles.saving} role="status">{devices.length
            ? `${devices.length} device${devices.length === 1 ? '' : 's'} found` : 'No devices found'}</span>}
          <div className={styles.wideField}>
            <label htmlFor="cast-address">Dashboard address</label>
            <input id="cast-address" className={styles.pathInput} inputMode="url" spellCheck={false} {...field('lan_url')} />
            <small>The Chromecast must be able to reach it, so localhost will not work.</small>
            {!cfg.lan_url && HERE && <button type="button" data-kind="text" onClick={() => setCfg(c => ({ ...c, lan_url: HERE }))}>Use {HERE}</button>}
          </div>
          <label className={styles.field}>Show each aircraft for (seconds)
            <input inputMode="numeric" className={styles.rangeInput} {...field('display_seconds')} />
          </label>
          <label className={styles.field}>Show it again after (minutes)
            <input inputMode="numeric" className={styles.rangeInput} {...field('cooldown_minutes')} />
          </label>
          <label className={styles.field}>From
            <input type="time" {...field('active_hours_start')} />
          </label>
          <label className={styles.field}>Until
            <input type="time" {...field('active_hours_end')} />
          </label>
          <span className={styles.saving}>Blank: always</span>
          <div className={styles.formEnd}>
            <button type="submit" data-kind="primary" disabled={cfgSaving || !draft}>{cfgSaving ? 'Saving…' : 'Save'}</button>
            <button type="button" onClick={test} disabled={testing || !!draft || !saved.device_name || !saved.lan_url}>
              {testing ? 'Sending…' : 'Send test'}</button>
            <Message msg={cfgMsg} />
          </div>
        </form>
      )}

      <CastRules onRules={setRules} />
    </section>
  )
}

// ---------------------------------------------------------------------------
// Page root
// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// Aircraft location
// ---------------------------------------------------------------------------
function PulsePlacesSwitch() {
  const { data: mode, setData, error, load } = useSettings('/api/radar/pulse-places')
  const [busy, setBusy] = useState(false)
  const [msg, setMsg] = useState(null)

  const toggle = async () => {
    if (busy) return
    setBusy(true); setMsg(null)
    try {
      setData(await requestJson(`${API_BASE}/api/radar/pulse-places`, 'PUT', { enabled: !mode.enabled }))
      setMsg({ ok: true, text: 'Saved' })
    } catch (e) {
      setMsg(failed(e))
    } finally {
      setBusy(false)
    }
  }

  if (!mode) return <NotLoaded what="the pulse timing setting" error={error} retry={load} />
  return <>
    <div className={styles.triggerRow}>
      <label>
        <input type="checkbox" checked={mode.enabled} aria-busy={busy} onChange={toggle} />
        <span className={styles.toggleLabel}>Use pulse timing for radars without a pin</span>
      </label>
      <Message msg={msg} />
    </div>
    <p className={styles.hint}>
      The timing of a radar's pulses can show where it is, often within 200 m. Your pins always come first.
    </p>
  </>
}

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
          <label>
            <input type="checkbox" checked={mode.enabled} aria-busy={busy} onChange={toggle} />
            <span className={styles.toggleLabel}>Locate aircraft without ADS-B</span>
          </label>
          <Message msg={msg} />
        </div>
        {mode.enabled && mode.reason && <p className={styles.hint} role="status">{describeUnavailable(mode.reason)}</p>}
      </>}
      <PulsePlacesSwitch />
    </section>
  )
}

// Corrections closer than this change no picture of the past enough to ask about.
const MOVE_NM = 1

function ReceiverSection({ onChange }) {
  const { data: saved, setData, error, load } = useSettings('/api/receiver-location')
  const [draft, setDraft] = useState(null)   // the text while it differs from what is saved
  const [saving, setSaving] = useState(false)
  const [msg, setMsg] = useState(null)
  useUnsaved(draft != null, 'receiver location')

  const placed = saved?.lat != null && saved?.lon != null
  const text = placed ? `${saved.lat}, ${saved.lon}` : ''

  const save = async event => {
    event.preventDefault()
    if (saving || draft == null) return
    const place = parsePosition(draft)
    if (!place) return setMsg({ ok: false, text: 'Enter a latitude and longitude, such as 52.3316, 4.7178' })
    const moved = placed ? haversineNm(saved.lat, saved.lon, place.lat, place.lon) : 0
    if (moved > MOVE_NM && !await confirmAction({
      title: `Move the receiver ${moved < 10 ? moved.toFixed(1) : Math.round(moved).toLocaleString()} nm?`,
      text: 'Past flights are stored by range and bearing, so Coverage, Traffic flow and replays will draw them '
        + 'around the new place. Radars already found and pins are kept.\n\nTo undo this, enter the old location again.',
      action: 'Move receiver',
    })) return
    setSaving(true); setMsg(null)
    try {
      const fresh = await requestJson(`${API_BASE}/api/receiver-location`, 'PUT', place)
      setData(fresh)
      setDraft(now => now === draft ? null : now)
      onChange([fresh.lat, fresh.lon])
      setMsg({ ok: true, text: 'Saved' })
    } catch (e) {
      setMsg(failed(e))
    } finally {
      setSaving(false)
    }
  }

  return (
    <section className={styles.card}>
      <div className={styles.cardHeader}>
        <h2 className={styles.cardTitle}>Receiver location</h2>
        {saved && !placed && <span className={styles.badgeDim}>Not set</span>}
        {draft != null && <span className={styles.unsaved}>Unsaved changes</span>}
      </div>
      <p className={styles.hint}>
        Where your antenna is. Range, bearing, Sky, Coverage and radars are worked out from it.
      </p>
      {!saved ? <NotLoaded what="the receiver location" error={error} retry={load} /> : (
        <form className={styles.form} onSubmit={save}>
          <label className={styles.field}>Latitude, longitude
            <input className={styles.placeInput} placeholder="52.3316, 4.7178" spellCheck={false}
              value={draft ?? text} disabled={saving} aria-invalid={msg?.ok === false}
              onChange={e => { setDraft(e.target.value === text ? null : e.target.value); setMsg(null) }} />
          </label>
          <button type="submit" data-kind="primary" disabled={saving || draft == null}>{saving ? 'Saving…' : 'Save'}</button>
          <Message msg={msg} />
        </form>
      )}
    </section>
  )
}

function Card({ title, hint, children }) {
  return (
    <section className={styles.card}>
      <div className={styles.cardHeader}><h2 className={styles.cardTitle}>{title}</h2></div>
      {hint && <p className={styles.hint}>{hint}</p>}
      {children}
    </section>
  )
}

const LOOK_NAMES = [['atlas', 'Atlas: navy and ivory'], ['classic', 'Classic: black and grey']]

function AppearanceSection() {
  const [msg, setMsg] = useState(null)
  const choose = look => {
    try { changeLook(look) } catch { setMsg({ ok: false, text: 'Not changed: this browser does not keep settings for this page.' }) }
  }
  return (
    <Card title="Appearance" hint="Kept in this browser only. The page loads again when you change it, so save other changes first.">
      <div className={styles.looks} role="radiogroup" aria-label="Look of the dashboard">
        {LOOK_NAMES.map(([look, name]) => (
          <label key={look}>
            <input type="radio" name="look" checked={LOOK === look} onChange={() => choose(look)} />
            <span className={styles.toggleLabel}>{name}</span>
          </label>
        ))}
      </div>
      <Message msg={msg} />
    </Card>
  )
}

export default function SettingsPage({ onLocalise, onReceiver, onSettings }) {
  const server = useSettings('/api/settings')
  return (
    <main className={styles.main}>
      <Card title="Receiver" hint="Where messages come from: readsb, dump1090-fa or another program with a Beast output.">
        <ServerSettings server={server} fields={RECEIVER_FIELDS} onSaved={onSettings} test />
      </Card>
      <ReceiverSection onChange={onReceiver} />
      <Card title="MLAT sources" hint="Name@host:port for each source, with commas between them.">
        <ServerSettings server={server} fields={MLAT_FIELDS} />
      </Card>
      <AlertsSection server={server} />
      <WatchlistSection />
      <CastSection />
      <LocationSection onChange={onLocalise} />
      <AppearanceSection />
      <BackupSection />
      <MergeSection />
      <Card title="More settings">
        {MORE_GROUPS.map(({ title, fields }) => (
          <details key={title}>
            <summary>{title}</summary>
            <ServerSettings server={server} fields={fields} onSaved={onSettings} />
          </details>
        ))}
      </Card>
      <UpdatesSection />
    </main>
  )
}
