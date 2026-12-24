import { useEffect, useState } from 'react'
import { askBeforeLeaving } from '../utils/address'
import { parsePosition, pinRequest, radarLabel } from '../utils/radarList'
import pageStyles from '../pages/RadarPage.module.css'
import styles from './RadarListPanel.module.css'
import { confirmAction } from '../utils/confirm'

const API_BASE = import.meta.env.PROD ? '' : 'http://localhost:8000'

// position is the panel's, so that a click on the map can fill it in. dirtyRef tells
// the panel whether there is anything to lose; viewing names another radar the
// page is showing, whose map clicks still place this radar's pin.
export default function PinEditor({ radar, position, setPosition, onSaved, onClose, dirtyRef, viewing, onBusy, missing }) {
  const editable = radar.pin ?? null
  const [note, setNote] = useState(editable?.note ?? '')
  const [initial] = useState(() => ({ position, note: editable?.note ?? '' }))
  const dirty = position !== initial.position || note !== initial.note
  dirtyRef.current = dirty
  useEffect(() => dirty ? askBeforeLeaving(`Discard the unsaved pin for radar ${radarLabel(radar)}?`) : undefined, [dirty, radar])
  const [busy, setBusyState] = useState(false)
  // The panel holds every other Edit while a save is under way, so its outcome always lands here,
  // and the fields and map picking are held too: what is sent is what the editor shows.
  const setBusy = value => {
    setBusyState(value)
    onBusy(value)
  }
  useEffect(() => () => onBusy(false), [onBusy])
  const [error, setError] = useState(null)
  const label = radarLabel(radar)

  async function send(pin) {
    setBusy(true)
    setError(null)
    try {
      const { path, options } = pinRequest(radar, pin)
      const response = await fetch(`${API_BASE}${path}`, options)
      if (!response.ok) throw new Error(`HTTP ${response.status}`)
      const { updated = true, persisted } = await response.json()
      if (!updated) throw new Error('not saved')
      // Not persisted: the server already uses the pin, but could not store it yet.
      await onSaved(persisted)
      onClose()
    } catch {
      setError('Pin not saved. Try again.')
      setBusy(false)
    }
  }

  function save(event) {
    event.preventDefault()
    const place = parsePosition(position)
    if (place) send({ ...place, note: note.trim() || null })
    else setError('Enter a latitude and longitude, such as 52.3316, 4.7178.')
  }

  async function clear() {
    const name = editable.note ? `${editable.note}\n` : ''
    if (await confirmAction({
      title: `Clear the pin of radar ${label}?`,
      text: `${name}${editable.lat}, ${editable.lon}\n\nThis cannot be undone.`,
      action: 'Clear pin',
    })) send(null)
  }

  async function cancel() {
    if (!dirty || await confirmAction({ title: `Discard the unsaved pin for radar ${label}?`, action: 'Discard', keep: 'Keep editing' })) onClose()
  }

  return (
    <form className={styles.editor} onSubmit={save} aria-label={`Pin for radar ${label}`}>
      <div className={styles.editorTitle}>Pin for radar {label}</div>
      <div className={styles.editorHint}>
        Click the antenna on the map, or enter its position. The pin replaces the estimated location.
      </div>
      {missing && (
        <div className={styles.editorWarning} role="status">
          Radar {label} is no longer listed. This pin may not save.
        </div>
      )}
      {viewing && (
        <div className={styles.editorWarning} role="status">
          Showing radar {viewing}. Clicks on the map still place the pin for radar {label}.
        </div>
      )}
      <label>
        Latitude, longitude
        <input autoFocus className={pageStyles.controlInput} value={position} onChange={event => setPosition(event.target.value)} placeholder="52.3316, 4.7178" disabled={busy} />
      </label>
      <label>
        Name
        <input className={pageStyles.controlInput} value={note} onChange={event => setNote(event.target.value)} maxLength={500} disabled={busy} />
      </label>
      <div className={styles.editorButtons}>
        <button type="submit" data-kind="primary" disabled={busy}>Save pin for {label}</button>
        {editable && <button type="button" onClick={clear} disabled={busy}>Clear pin</button>}
        <button type="button" onClick={cancel} disabled={busy}>Cancel</button>
      </div>
      {error && <div className={styles.error} role="alert">{error}</div>}
    </form>
  )
}
