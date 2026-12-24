import { LiveCode } from './LiveBeam'
import { codeName } from '../utils/codeName'
import styles from './RadarPanel.module.css'

/** Where RadarPanel goes, when a code is chosen and no radar is open: all the radars on it at work. */
export default function CodePanel({ iid, radars, current, receiver, onOpen, onClose }) {
  const located = radars.filter(radar => radar.iid === iid && radar.confirmed).length
  return (
    <aside className={styles.panel} data-radar-panel aria-label={`Code ${codeName(iid)}`}>
      <header>
        <h3>Code {codeName(iid)}<span>{located} radar{located === 1 ? '' : 's'}</span></h3>
        <button type="button" className={styles.close} onClick={onClose} aria-label="Show all codes">✕</button>
      </header>
      <LiveCode key={iid} iid={iid} radars={radars} current={current} receiver={receiver} onOpen={onOpen} />
    </aside>
  )
}
