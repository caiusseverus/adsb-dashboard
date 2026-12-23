import styles from './RequestState.module.css'

const DAY_MS = 86_400_000

function readAt(ms) {
  const time = new Date(ms).toISOString()
  return (Date.now() - ms < DAY_MS ? '' : time.slice(0, 10) + ' ') + time.slice(11, 16) + ' UTC'
}

/**
 * Says how a useResource read stands: loading, failed, or showing older data than it should.
 * Draws nothing when all is well, so it goes above the data itself. `name` follows "Loading".
 */
export function RequestState({ resource: { data, at, error, polling, retry }, name }) {
  if (!error) {
    return data !== undefined ? null : (
      <div className={styles.wrap} role="status"><span className={styles.spinner} />Loading {name}…</div>
    )
  }
  const reason = error.replace(/\.$/, '')
  const button = <button type="button" className={styles.retryBtn} onClick={retry}>Retry</button>
  if (data === undefined) {
    return <div className={styles.wrap} role="alert"><span className={styles.failed}>Could not load {name}: {reason}.</span> {button}</div>
  }
  return (
    <div className={styles.wrap} role="status">
      <span className={styles.stale}>Not updated since {readAt(at)}: {reason}.{polling && ' Trying again.'}</span> {button}
    </div>
  )
}

/** When a page that does not refresh by itself was read, and the button to read it again. */
export function Updated({ at, onRefresh }) {
  return at ? (
    <span className={styles.wrap}>Updated {readAt(at)}
      <button type="button" className={styles.retryBtn} onClick={onRefresh}>Refresh</button></span>
  ) : null
}
