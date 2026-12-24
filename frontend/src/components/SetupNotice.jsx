import { openPage } from '../utils/address'
import styles from './SetupNotice.module.css'

// Says which setting is missing, what that costs on this page, and how to set it.
export default function SetupNotice({ notice }) {
  return (
    <div className={notice.replacesPage ? `${styles.notice} ${styles.page}` : styles.notice} role="status">
      <strong>{notice.title}</strong> · {notice.effect}{' '}
      <button type="button" onClick={() => openPage('settings')}>Set it in Settings</button>
    </div>
  )
}
