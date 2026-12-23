import { Fragment } from 'react'
import styles from './SetupNotice.module.css'

// Says which setting is missing, what that costs on this page, and how to set it.
export default function SetupNotice({ notice }) {
  return (
    <div className={notice.replacesPage ? `${styles.notice} ${styles.page}` : styles.notice} role="status">
      <strong>{notice.title}</strong> · {notice.effect}{' '}
      <span>Set {notice.names.map((name, i) => <Fragment key={name}>{i > 0 && ' and '}<code>{name}</code></Fragment>)} in
        the server’s <code>backend/.env</code>, or in <code>docker-compose.yml</code> with Docker, then restart the dashboard.</span>
    </div>
  )
}
