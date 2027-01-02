import { useEffect, useState } from 'react'
import { BEAST_FIELDS } from '../utils/serverSettings'
import { requestJson } from '../utils/serverError'
import styles from '../pages/SettingsPage.module.css'

const API_BASE = import.meta.env.PROD ? '' : 'http://localhost:8000'
const fields = Object.fromEntries(BEAST_FIELDS.map(field => [field.name, field]))

export default function BeastControls({ saved, draft, edit }) {
  const [status, setStatus] = useState(null)
  useEffect(() => {
    const controller = new AbortController()
    let timer
    async function check() {
      const result = await requestJson(API_BASE + '/api/settings/beast-control', 'GET', undefined, controller.signal)
        .catch(() => ({ state: 'unknown' }))
      if (controller.signal.aborted) return
      setStatus(result)
      if (saved.BEAST_CONTROL && result.state !== 'unavailable') {
        timer = setTimeout(check, result.state === 'pending' ? 1500 : 10000)
      }
    }
    setStatus(null)
    check()
    return () => { controller.abort(); clearTimeout(timer) }
  }, [saved])

  if (status?.state === 'unavailable' || (!status && saved.INGEST_MODE === 'readsb')) return null

  const options = { ...saved, ...draft }
  const moved = 'BEAST_PORT' in draft || 'BEAST_HOST' in draft
  const changed = moved || BEAST_FIELDS.some(f => f.name !== 'MODE_AC_RADAR_ENABLED' && f.name in draft)
  const toggle = (key, disabled = false) => (
    <label><input type="checkbox" checked={!!options[key]} disabled={disabled}
      onChange={e => edit(fields[key], e.target.checked)} /> {fields[key].label}</label>
  )
  return (
    <div className={styles.beastControls}>
      {toggle('MODE_AC_RADAR_ENABLED', moved)}
      <small>{moved ? 'Save the new address and port before enabling Mode A/C.' :
        'Opens another connection and sends the J command. Only use a splitter with independent client settings. This adds network traffic and processor load.'}</small>
      {toggle('BEAST_CONTROL')}
      {options.BEAST_CONTROL && <>
        <small>Use only with a receiver or beast-splitter port that accepts commands. Save applies these options on this connection and every reconnect.</small>
        <div className={styles.beastOptions}>
          <div>
            <strong>Message filters</strong>
            {toggle('BEAST_DF_FILTER')}
            {options.BEAST_DF_FILTER && <small>This also stops altitude, squawk and Comm-B replies. Aircraft without ADS-B then have no altitude or squawk, and radar analysis is limited.</small>}
            {toggle('BEAST_MODE_AC')}
            {options.BEAST_MODE_AC && <small>The main connection discards Mode A/C. Radar Finder uses a separate connection.</small>}
            {toggle('BEAST_CLASSIC')}
            <small>Leave unchecked for Radarcape (R) ports, even with a Classic receiver. The Classic filter command changes timestamps on R ports.</small>
            {options.BEAST_CLASSIC && toggle('BEAST_SUPPRESS_045', options.BEAST_DF_FILTER)}
          </div>
          <div>
            <strong>Error handling</strong>
            {toggle('BEAST_CRC', options.BEAST_VERBATIM)}
            {toggle('BEAST_FEC', options.BEAST_VERBATIM)}
            {toggle('BEAST_VERBATIM')}
            <small>Verbatim mode bypasses CRC filtering and error correction for diagnostics.</small>
          </div>
        </div>
        <small role="status">
          {changed ? 'Save to send these settings.' :
            status?.state === 'sent' ? 'Commands sent on connection ' + status.generation + '. The receiver does not confirm individual commands.' :
            status?.state === 'failed' ? 'Could not send commands. Retrying on reconnect.' :
            status?.state === 'unknown' ? 'Command status unavailable.' : 'Waiting to send commands…'}
        </small>
      </>}
    </div>
  )
}
