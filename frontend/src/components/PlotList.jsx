import { useState } from 'react'
import styles from './PlotList.module.css'

/**
 * The aircraft or codes drawn in a plot, as buttons, for those who cannot point at it.
 * items: { id, text, detail, pressed }
 */
export default function PlotList({ label, items, onSelect }) {
  const [open, setOpen] = useState(false)
  return (
    <details className={styles.list} onToggle={event => setOpen(event.currentTarget.open)}>
      <summary>{label} ({items.length})</summary>
      {open && (items.length ? (
        <ul>
          {items.map(item => (
            <li key={item.id}>
              <button type="button" aria-pressed={item.pressed} onClick={() => onSelect(item.id)}>
                <strong>{item.text}</strong>{item.detail && <span>{item.detail}</span>}
              </button>
            </li>
          ))}
        </ul>
      ) : <p>None now.</p>)}
    </details>
  )
}
