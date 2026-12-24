import { useCallback, useEffect, useState } from 'react'
import { askBeforeLeaving } from '../utils/address'
import { requestJson } from '../utils/serverError'
import styles from '../pages/SettingsPage.module.css'

const API_BASE = import.meta.env.PROD ? '' : 'http://localhost:8000'

// Reads settings from the server. data stays null until they are known, so that a form
// never shows defaults as if they were saved.
export function useSettings(path) {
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

export function NotLoaded({ what, error, retry }) {
  if (!error) return <div className={styles.empty}>Loading…</div>
  return (
    <div className={styles.msgErr} role="alert">
      Could not load {what}: {error}. <button onClick={retry}>Retry</button>
    </div>
  )
}

export function Message({ msg }) {
  return msg && <span className={msg.ok ? styles.msgOk : styles.msgErr} role={msg.ok ? 'status' : 'alert'}>{msg.text}</span>
}

export const failed = (e, what = 'Not saved') => ({ ok: false, text: `${what}: ${e.message}` })

// While a form holds unsaved edits, leaving the page asks first.
export function useUnsaved(unsaved, what) {
  useEffect(() => unsaved ? askBeforeLeaving(`Discard the unsaved ${what}?`) : undefined, [unsaved, what])
}
