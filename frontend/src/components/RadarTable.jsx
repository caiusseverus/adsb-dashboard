import { COLUMNS } from '../utils/radarTable'
import { formatAgo } from '../utils/radarList'
import pageStyles from '../pages/RadarPage.module.css'
import styles from './RadarTable.module.css'

export const rowId = id => `radar-row-${id}`
export const TONES = { good: '#3fb950', warn: '#d29922', none: '#9da7b3' }

function Heading({ name, label, sort, onSort }) {
  const down = sort === `-${name}`
  const active = down || sort === name
  return (
    <th className={styles[name]} aria-sort={active ? (down ? 'descending' : 'ascending') : undefined}>
      <button type="button" onClick={() => onSort(active && !down ? `-${name}` : name)}>
        {label}<span aria-hidden="true">{active ? (down ? ' ▼' : ' ▲') : ''}</span>
      </button>
    </th>
  )
}

// Arrow keys, Home and End move between the radars; Enter opens one.
function moveFocus(event) {
  const step = { ArrowDown: 1, ArrowUp: -1, Home: -Infinity, End: Infinity }[event.key]
  if (step == null) return
  const buttons = [...event.currentTarget.querySelectorAll('button')]
  const at = buttons.indexOf(event.target)
  if (at < 0) return
  event.preventDefault()
  buttons[Math.min(buttons.length - 1, Math.max(0, at + step))].focus()
}

/** rows: as radarRow gives them, in order. */
export default function RadarTable({ rows, openId, sort, onSort, onOpen, now }) {
  return (
    <div className={styles.wrap}>
      <table className={`${pageStyles.table} ${styles.table}`}>
        <thead>
          <tr>{COLUMNS.map(([name, label]) => <Heading key={name} name={name} label={label} sort={sort} onSort={onSort} />)}</tr>
        </thead>
        <tbody onKeyDown={moveFocus}>
          {rows.map(({ radar, label, name, from, sync, pin }) => {
            const open = radar.id != null && radar.id === openId
            // The whole row can be clicked; its button does the same for the keyboard.
            return (
              <tr key={radar.id ?? `${radar.iid}:${radar.first_seen}`} className={open ? pageStyles.rowSelected : pageStyles.row}
                onClick={() => { if (radar.id != null) onOpen(radar.id) }}>
                <td className={styles.radar}>
                  <button type="button" id={rowId(radar.id)} aria-current={open ? 'true' : undefined} disabled={radar.id == null}>
                    <strong>{label}</strong>{name && <span className={styles.name}> {name}</span>}
                  </button>
                  {!radar.confirmed && <span className={styles.possible}>Possible</span>}
                </td>
                <td className={styles.distance}>{from ? from.short : '—'}</td>
                <td className={styles.sync} style={{ color: TONES[sync.tone] }}>{sync.text}</td>
                <td className={styles.rotation}>{radar.period_s.toFixed(2)} s</td>
                <td className={styles.located}>{formatAgo(radar.last_seen, now)}</td>
                <td className={styles.pin} style={{ color: TONES[pin.tone] }}>{pin.text}</td>
              </tr>
            )
          })}
        </tbody>
      </table>
    </div>
  )
}
