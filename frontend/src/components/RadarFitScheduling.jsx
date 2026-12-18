import { useState } from 'react'
import { currentRadarCodes, reloadRadarCodes } from '../hooks/useRadarCodes'
import { confirmSavedFitScheduling, describeFitScheduling } from '../utils/radarFitScheduling'
import styles from '../pages/RadarPage.module.css'

const API_BASE = import.meta.env.PROD ? '' : 'http://localhost:8000'
const URL = `${API_BASE}/api/radar/fit-scheduling`
const TIMEOUT_MS = 10_000

export default function RadarFitScheduling({ setting, search, failed }) {
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState(false)

  async function change(event) {
    const enabled = event.target.checked
    setError(false)
    setBusy(true)
    try {
      const response = await fetch(URL, {
        method: 'PUT', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ enabled }),
        signal: AbortSignal.timeout(TIMEOUT_MS),
      })
      if (!response.ok) throw new Error('setting was not confirmed')
      // An in-flight poll may have started before the PUT. The shared
      // store's reload waits for it, then reads again; only polled state is
      // displayed, so overlapping writers cannot overwrite newer data locally.
      if (!await confirmSavedFitScheduling(enabled, reloadRadarCodes, currentRadarCodes)) {
        throw new Error('saved state could not be confirmed')
      }
    } catch {
      setError(true)
    } finally {
      setBusy(false)
    }
  }

  if (!setting && !error) return null
  return (
    <div className={styles.sectionLead}>
      <label>
        <input type="checkbox" checked={setting?.enabled === true}
          disabled={setting?.configurable !== true || busy} onChange={change} />
        {' '}Fit as soon as eligible
      </label>
      <div>Skips CPU pacing and routine fit waits. Fresh positioned data and all fit quality checks still apply. May increase CPU use.</div>
      <div role="status">
        {busy ? 'Saving preference…'
          : failed || setting == null ? 'Saved preference unavailable on the latest Radar refresh.'
          : describeFitScheduling(setting, search)}
      </div>
      {error && <div role="status">Last save could not be confirmed when attempted. Any saved preference shown above comes from the latest successful read.</div>}
    </div>
  )
}
