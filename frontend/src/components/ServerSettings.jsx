import { useId, useState } from 'react'
import { requestJson } from '../utils/serverError'
import { BEAST_FIELDS, CONNECTION, RECEIVER_FIELDS, fieldText, fieldValue, inLabels, unsavedAfter } from '../utils/serverSettings'
import { Message, NotLoaded, failed, useUnsaved } from './settingsParts'
import BeastControls from './BeastControls'
import styles from '../pages/SettingsPage.module.css'

const API_BASE = import.meta.env.PROD ? '' : 'http://localhost:8000'

function Field({ field, value, saved, countries, onChange }) {
  const list = useId()
  const { label, type, wide, placeholder, options } = field
  if (type === 'switch') return (
    <label><input type="checkbox" checked={value} onChange={e => onChange(e.target.checked)} />
      <span className={styles.toggleLabel}> {label}</span></label>
  )
  if (type === 'choice') return (
    <label className={styles.field}>{label}
      <select value={value} onChange={e => onChange(e.target.value)}>
        {options.map(([id, text]) => <option key={id} value={id}>{text}</option>)}
      </select>
    </label>
  )
  return (
    <label className={styles.field}>{label}
      <input className={type === 'number' ? styles.rangeInput : wide ? styles.placeInput : undefined}
        type={type === 'secret' ? 'password' : 'text'} autoComplete={type === 'secret' ? 'new-password' : 'off'}
        inputMode={type === 'number' ? 'decimal' : undefined} spellCheck={false} list={type === 'country' ? list : undefined}
        placeholder={type === 'secret' && saved ? 'Saved' : placeholder}
        value={value} onChange={e => onChange(e.target.value)} />
      {type === 'country' && <datalist id={list}>{countries.map(name => <option key={name} value={name} />)}</datalist>}
    </label>
  )
}

/** A form for some of the server's settings. `server` is what useSettings('/api/settings') gives. */
export default function ServerSettings({ server, fields, onSaved, test = false }) {
  const { data, setData, error, load } = server
  const [draft, setDraft] = useState({})   // name → text, while there are unsaved edits
  const [busy, setBusy] = useState(null)
  const [msg, setMsg] = useState(null)
  const edited = Object.keys(draft).length > 0
  useUnsaved(edited, 'settings')
  if (!data) return <NotLoaded what="the settings" error={error} retry={load} />

  const receiver = fields === RECEIVER_FIELDS
  const valueOf = field => draft[field.name] ?? fieldText(field, data.values[field.name])
  const edit = (field, value) => {
    setMsg(null)
    setDraft(({ [field.name]: _, ...rest }) => {
      if (receiver && ['BEAST_HOST', 'BEAST_PORT'].includes(field.name)) {
        // An opt-in is only valid for the address and port where it was made.
        for (const key of ['BEAST_CONTROL', 'BEAST_CLASSIC']) {
          if (busy === 'save' || data.values[key]) rest[key] = false
          else delete rest[key]
        }
      }
      // During a save the old value counts as an edit too: it undoes what is being saved.
      return busy !== 'save' && value === fieldText(field, data.values[field.name]) ? rest : { ...rest, [field.name]: value }
    })
  }

  // sent: the part of the draft that the changes save
  const send = async (changes, sent) => {
    setBusy('save'); setMsg(null)
    try {
      const fresh = await requestJson(`${API_BASE}/api/settings`, 'PUT', { changes })
      setData(fresh)
      setDraft(now => unsavedAfter(now, sent, fields, fresh.values))
      setMsg({ ok: true, text: 'Saved' })
      onSaved?.()
    } catch (e) {
      setMsg(failed({ message: inLabels(e.message, fields) }))
    } finally {
      setBusy(null)
    }
  }
  const save = event => {
    event.preventDefault()
    const changes = Object.fromEntries(fields.filter(f => f.name in draft).map(f => [f.name, fieldValue(f, draft[f.name])]))
    if (receiver && ('BEAST_HOST' in draft || 'BEAST_PORT' in draft)) {
      // Rechecking a box may match the old endpoint's value and leave no draft entry.
      for (const key of ['BEAST_CONTROL', 'BEAST_CLASSIC']) changes[key] = draft[key] ?? data.values[key]
    }
    send(changes, draft)
  }

  const connect = async () => {
    setBusy('test'); setMsg(null)
    try {
      const [host, port] = ['BEAST_HOST', 'BEAST_PORT'].map(name => valueOf(fields.find(f => f.name === name)))
      setMsg(CONNECTION[(await requestJson(`${API_BASE}/api/setup/test`, 'POST', { host, port: Number(port) })).result])
    } catch (e) {
      setMsg(failed(e, 'Not tested'))
    } finally {
      setBusy(null)
    }
  }

  const restart = async () => {
    setBusy('restart'); setMsg(null)
    try {
      await requestJson(`${API_BASE}/api/settings/restart`, 'POST', {})
      setMsg({ ok: true, text: 'Restarting…' })
      setTimeout(load, 15_000)
    } catch (e) {
      setMsg(failed(e, 'Not restarted'))
    } finally {
      setBusy(null)
    }
  }

  const secrets = fields.filter(f => f.type === 'secret' && data.set[f.name])
  const waiting = fields.some(f => data.restart.includes(f.name))
  return (
    <form className={styles.form} onSubmit={save}>
      {fields.filter(field => !BEAST_FIELDS.includes(field)).map(field => <Field key={field.name} field={field} value={valueOf(field)} saved={data.set[field.name]}
        countries={data.countries} onChange={value => edit(field, value)} />)}
      {receiver && <BeastControls saved={data.values} draft={draft} edit={edit} />}
      <div className={styles.formEnd}>
        <button type="submit" data-kind="primary" disabled={!edited || !!busy}>{busy === 'save' ? 'Saving…' : 'Save'}</button>
        {test && <button type="button" onClick={connect} disabled={!!busy}>{busy === 'test' ? 'Testing…' : 'Test connection'}</button>}
        {secrets.map(f => <button key={f.name} type="button" data-kind="text" disabled={!!busy}
          onClick={() => send({ [f.name]: '' }, {})}>Remove {f.label}</button>)}
        <Message msg={msg} />
      </div>
      {waiting && <span role="status">Takes effect after a restart.{data.can_restart
        ? <button type="button" onClick={restart} disabled={!!busy}>Restart now</button>
        : ' Restart the dashboard on the server.'}</span>}
    </form>
  )
}
