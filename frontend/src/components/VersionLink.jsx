import { openPageWith } from '../utils/address'
import styles from './VersionLink.module.css'

export default function VersionLink({ version }) {
  if (!version?.name) return null
  const { name, release } = version
  return (
    <button type="button" className={styles.version} title={`Version ${name}`} aria-label={`Version ${name}. Updates`}
      onClick={() => openPageWith('settings', { section: 'updates' })}>
      {release ? name : 'Development'}
    </button>
  )
}
