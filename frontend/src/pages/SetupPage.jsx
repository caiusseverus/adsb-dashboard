import { useEffect, useState } from 'react'
import { requestJson } from '../utils/serverError'
import { parsePosition } from '../utils/radarList'
import { CONNECTION } from '../utils/serverSettings'
import { Message, failed } from '../components/settingsParts'
import settings from './SettingsPage.module.css'
import styles from './SetupPage.module.css'

const API_BASE = import.meta.env.PROD ? '' : 'http://localhost:8000'

/** The first screen of a new installation. */
export default function SetupPage({ onDone }) {
  const [form, setForm] = useState({ host: '', port: '30005', place: '', country: '', password: '' })
  const [countries, setCountries] = useState([])
  const [connection, setConnection] = useState(null)
  const [busy, setBusy] = useState('find')
  const [msg, setMsg] = useState(null)
  const field = name => ({ value: form[name], onChange: event => {
    const { value } = event.target
    setForm(old => ({ ...old, [name]: value }))
    setMsg(null)
    if (name === 'host' || name === 'port') setConnection(null)
  } })

  useEffect(() => {
    let left = false
    requestJson(`${API_BASE}/api/setup`).then(({ countries }) => { if (!left) setCountries(countries) }, () => {})
    requestJson(`${API_BASE}/api/setup/find`).then(({ host, port, result }) => {
      if (left || !host) return
      // Anything typed meanwhile stays.
      setForm(old => old.host ? old : { ...old, host, port: String(port) })
      setConnection(CONNECTION[result])
    }, () => {}).finally(() => { if (!left) setBusy(null) })
    return () => { left = true }
  }, [])

  const test = async () => {
    setBusy('test'); setConnection(null)
    try {
      setConnection(CONNECTION[(await requestJson(`${API_BASE}/api/setup/test`, 'POST', { host: form.host, port: Number(form.port) })).result])
    } catch (e) {
      setConnection(failed(e, 'Not tested'))
    } finally {
      setBusy(null)
    }
  }

  const save = async event => {
    event.preventDefault()
    const place = form.place.trim() ? parsePosition(form.place) : {}
    if (!place) return setMsg({ ok: false, text: 'Enter a latitude and longitude, such as 52.3316, 4.7178' })
    if (!form.host.trim()) return setMsg({ ok: false, text: 'Enter the address of your receiver' })
    setBusy('save'); setMsg(null)
    try {
      await requestJson(`${API_BASE}/api/setup`, 'POST', {
        host: form.host, port: Number(form.port), lat: place.lat ?? null, lon: place.lon ?? null,
        country: form.country, password: form.password,
      })
      onDone()
    } catch (e) {
      setMsg(failed(e))
      setBusy(null)
    }
  }

  return (
    <main className={styles.page}>
      <h1>Set up ADS-B Dashboard</h1>
      <form onSubmit={save}>
        <fieldset>
          <legend>Receiver</legend>
          <p>The computer that runs readsb, dump1090-fa or similar.</p>
          <div className={settings.form}>
            <label className={settings.field}>Address
              <input className={settings.placeInput} placeholder={busy === 'find' ? 'Looking…' : '192.168.1.10'} spellCheck={false} {...field('host')} />
            </label>
            <label className={settings.field}>Port
              <input className={settings.rangeInput} inputMode="numeric" {...field('port')} />
            </label>
            <button type="button" onClick={test} disabled={!form.host.trim() || busy === 'test' || busy === 'save'}>
              {busy === 'test' ? 'Testing…' : 'Test connection'}</button>
          </div>
          <Message msg={connection} />
        </fieldset>
        <fieldset>
          <legend>Optional</legend>
          <div className={settings.form}>
            <label className={settings.field}>Antenna location: latitude, longitude
              <input className={settings.placeInput} placeholder="52.3316, 4.7178" spellCheck={false} {...field('place')} />
            </label>
            <label className={settings.field}>Home country
              <input list="countries" className={settings.placeInput} {...field('country')} />
            </label>
            <datalist id="countries">{countries.map(name => <option key={name} value={name} />)}</datalist>
            <label className={settings.field}>Administrator password
              <input type="password" autoComplete="new-password" className={settings.placeInput} {...field('password')} />
            </label>
          </div>
          <p>The location gives range, Sky, Coverage and radars. The password is asked for before an update: use one you
            use nowhere else. All of this can be set later in Settings.</p>
        </fieldset>
        <div className={settings.formEnd}>
          <button type="submit" data-kind="primary" disabled={busy === 'save'}>{busy === 'save' ? 'Saving…' : 'Start'}</button>
          <Message msg={msg} />
        </div>
      </form>
    </main>
  )
}
