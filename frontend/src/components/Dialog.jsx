import { useLayoutEffect, useRef } from 'react'
import styles from './Dialog.module.css'

/**
 * A window over the page. The browser keeps the keyboard inside it, closes it on Escape and
 * afterwards returns to what opened it. `label` names it for screen readers.
 */
export default function Dialog({ label, onClose, className = '', children }) {
  const ref = useRef(null)
  useLayoutEffect(() => {
    const dialog = ref.current
    dialog.showModal()
    // Closed before it is taken out of the page, or the browser forgets where to return to.
    return () => dialog.close()
  }, [])
  return (
    <dialog ref={ref} className={`${styles.dialog} ${className}`} aria-label={label}
      onCancel={event => { if (event.target === ref.current) { event.preventDefault(); onClose() } }}
      // Some browsers close on a second Escape whatever the page says. An event of a close before the
      // dialog was opened again, as StrictMode does in development, finds it open.
      onClose={event => { if (event.target === ref.current && !ref.current.open) onClose() }}
      onMouseDown={event => { if (event.target === ref.current) onClose() }}>
      <div className={styles.content}>{children}</div>
    </dialog>
  )
}
