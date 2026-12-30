import { useCallback, useEffect, useRef, useState } from 'react'
import { requestJson } from '../utils/serverError'
import { poll } from '../utils/timed'
import { fmtDateTime } from '../utils/format'
import { useAddressText } from '../hooks/useUrlState'
import { readNotes } from '../utils/releaseNotes'
import { confirmAction } from '../utils/confirm'
import { Message, NotLoaded, failed } from './settingsParts'
import styles from '../pages/SettingsPage.module.css'

const API_BASE = import.meta.env.PROD ? '' : 'http://localhost:8000'
const request = (path, method, body, signal) => requestJson(`${API_BASE}/api/${path}`, method, body, signal)

const TAGS = { heading: 'h4', item: 'li', text: 'p' }

function Notes({ text }) {
  const blocks = readNotes(text)
  if (!blocks.length) return null
  return (
    <details>
      <summary>What is new</summary>
      <div className={styles.notes}>
        {blocks.map(({ kind, parts }, i) => {
          const Tag = TAGS[kind]
          return <Tag key={i}>{parts.map(({ text, bold, code }, j) =>
            bold ? <strong key={j}>{text}</strong> : code ? <code key={j}>{text}</code> : text)}</Tag>
        })}
      </div>
    </details>
  )
}

function Commands({ children }) {
  return <pre className={styles.commands}>{children}</pre>
}

// How to update where the button cannot.
function Steps({ method, version, previous }) {
  if (method === 'command') return <Commands>sudo adsb-dashboard update</Commands>
  if (method === 'source') return <p className={styles.hint}>This copy runs from source. Update it on the server.</p>
  return (
    <>
      <p className={styles.hint}>In the folder with docker-compose.yml, run this. In Dockge, open the stack and press Update.</p>
      <Commands>docker compose pull && docker compose up -d</Commands>
      <details>
        <summary>To go back to this version</summary>
        <Commands>{`docker compose stop
docker compose run --rm adsb-dashboard restore-database
echo ADSB_VERSION=${previous ?? version} >> .env
docker compose up -d`}</Commands>
      </details>
    </>
  )
}

function Progress({ progress, waiting }) {
  if (waiting) return <p role="status">Restarting. This page comes back by itself.</p>
  const { state, step, steps, number, from, to, message, finished } = progress
  if (state === 'running') return (
    <div role="status">
      <p>Updating to {to ?? 'the newest version'}: {step}</p>
      <progress max={steps} value={number} aria-label="Update progress" />
    </div>
  )
  const when = finished ? `, ${fmtDateTime(finished)}` : ''
  if (state === 'done') return <p className={styles.msgOk} role="status">Updated to {to}{when}</p>
  return <p className={styles.msgErr} role="alert">
    {state === 'rolled_back' ? `The update to ${to} did not work, so ${from} is back` : 'The update did not work'}{when}: {message}
  </p>
}

function Password({ data, reload, onSignedIn }) {
  const [password, setPassword] = useState('')
  const [old, setOld] = useState('')
  const [changing, setChanging] = useState(false)
  const [msg, setMsg] = useState(null)
  const first = !data.password_set
  const setting = first || changing

  const submit = async event => {
    event.preventDefault()
    setMsg(null)
    try {
      if (setting) await request('admin/password', 'POST', { new: password, old: first ? null : old })
      else await request('admin/sign-in', 'POST', { password })
      setPassword(''); setOld(''); setChanging(false)
      if (setting) setMsg({ ok: true, text: 'Password saved' })
      await reload()
      onSignedIn()
    } catch (e) {
      setMsg(failed(e, setting ? 'Not saved' : 'Not signed in'))
    }
  }

  if (data.signed_in && !changing) return (
    <div className={styles.form}>
      <button type="button" data-kind="text" onClick={() => setChanging(true)}>Change password</button>
      <button type="button" data-kind="text" onClick={async () => { await request('admin/sign-out', 'POST', {}); reload() }}>Sign out</button>
      <Message msg={msg} />
    </div>
  )
  return (
    <form className={styles.form} onSubmit={submit}>
      {changing && <label className={styles.field}>Old password
        <input type="password" autoComplete="current-password" value={old} onChange={e => setOld(e.target.value)} /></label>}
      <label className={styles.field}>{first ? 'Choose an administrator password' : changing ? 'New password' : 'Administrator password'}
        <input type="password" autoComplete={setting ? 'new-password' : 'current-password'} value={password}
          onChange={e => { setPassword(e.target.value); setMsg(null) }} />
      </label>
      <button type="submit" disabled={!password}>{setting ? 'Save password' : 'Sign in'}</button>
      {changing && <button type="button" onClick={() => setChanging(false)}>Cancel</button>}
      <Message msg={msg} />
      {first && <small>Needed to update from here. Use one you use nowhere else.</small>}
    </form>
  )
}

export default function UpdatesSection() {
  const [data, setData] = useState(null)
  const [error, setError] = useState(null)
  const [asked, setAsked] = useState(null)   // the time of the last result before an update was asked for here
  const [waiting, setWaiting] = useState(false)
  const [busy, setBusy] = useState(false)
  const [msg, setMsg] = useState(null)
  const section = useRef(null)
  const wanted = useAddressText('section') === 'updates'

  // An answer that was asked for before one already shown is left out.
  const order = useRef({ asked: 0, shown: 0 })
  const read = useCallback(async signal => {
    const turn = ++order.current.asked
    const fresh = await request('update', 'GET', undefined, signal)
    if (turn < order.current.shown) return
    order.current.shown = turn
    setData(fresh); setError(null); setWaiting(false)
  }, [])
  const lost = useCallback(e => { setError(e.message); setWaiting(true) }, [])
  const load = useCallback(() => read().catch(lost), [read, lost])
  useEffect(() => { load() }, [load])
  const loaded = !!data
  useEffect(() => { if (wanted && loaded) section.current?.scrollIntoView() }, [wanted, loaded])

  const progress = data?.progress
  const running = progress?.state === 'running' || (asked !== null && (progress?.finished ?? 0) === asked)
  useEffect(() => {
    if (!running) return
    return poll(read, { ms: 2000, onData: () => {}, onError: lost })
  }, [running, read, lost])

  if (!data) return (
    <section className={styles.card} ref={section}>
      <div className={styles.cardHeader}><h2 className={styles.cardTitle}>Updates</h2></div>
      <NotLoaded what="the version" error={error} retry={load} />
    </section>
  )

  const act = async (what, action) => {
    setBusy(true); setMsg(null)
    try { await action() } catch (e) { setMsg(failed(e, what)) } finally { setBusy(false) }
  }
  const check = () => act('Not checked', async () => { await request('update/check', 'POST', {}); await load() })
  const daily = () => act('Not saved', async () => {
    const { enabled } = await request('update/daily', 'PUT', { enabled: !data.daily })
    setData(old => ({ ...old, daily: enabled }))
  })
  const tests = event => act('Not saved', async () => {
    await request('update/tests', 'PUT', { enabled: event.target.value === 'tests' })
    await load()
  })
  const update = () => act('Not started', async () => {
    if (!await confirmAction({ title: `Update to ${latest.version}?`, action: 'Update',
      text: 'The dashboard restarts and records nothing for a few minutes. The database is copied first.' })) return
    await request('update/start', 'POST', {})
    setAsked(progress?.finished ?? 0)
  })

  const { latest, newer, method } = data
  return (
    <section className={styles.card} id="updates" ref={section}>
      <div className={styles.cardHeader}>
        <h2 className={styles.cardTitle}>Updates</h2>
        <span className={newer ? styles.badge : styles.badgeDim}>
          {newer ? `${latest.version} is available` : data.error || !latest ? 'Not checked' : 'Up to date'}</span>
      </div>
      <p className={styles.hint}>
        Version {data.version}{!data.release && ', development'}{data.built && `, built ${data.built.slice(0, 10)}`}.{' '}
        {data.checked && `Checked ${fmtDateTime(data.checked)}.`}
      </p>
      {data.error && <p className={styles.msgErr}>Could not check, {fmtDateTime(data.tried)}: {data.error}.</p>}
      {(running || progress) && <Progress waiting={running && waiting}
        progress={running && progress?.state !== 'running' ? { state: 'running', step: 'Starting', steps: 5, number: 0 } : progress} />}
      {newer && <Notes text={latest.notes} />}
      {newer && !running && method !== 'button' && <Steps method={method} version={data.version} previous={data.version} />}
      {method === 'button' && !running && <>
        <Password data={data} reload={load} onSignedIn={() => setMsg(null)} />
        {data.can_test && (data.signed_in ? (
          <div className={styles.form}>
            <label className={styles.field}>Offer
              <select value={data.tests ? 'tests' : 'releases'} onChange={tests} disabled={busy}>
                <option value="releases">Releases</option>
                <option value="tests">Test versions too</option>
              </select>
            </label>
            <small>Test versions come out before a release and may have faults.</small>
          </div>
        ) : data.tests && <p className={styles.hint}>Test versions are offered too.</p>)}
        {newer && data.signed_in && <div className={styles.form}>
          <button type="button" data-kind="primary" onClick={update} disabled={busy}>Update to {latest.version}</button>
        </div>}
      </>}
      <div className={styles.form}>
        <button type="button" onClick={check} disabled={busy || running}>Check now</button>
        <label><input type="checkbox" checked={data.daily} onChange={daily} /> <span className={styles.toggleLabel}>Check once a day</span></label>
        <Message msg={msg} />
      </div>
    </section>
  )
}
