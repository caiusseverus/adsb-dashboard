import { GRADIENT, HATCH } from '../utils/heatScale'
import styles from './Heatmap.module.css'

/** What the colours of a History chart mean, with the number at the light end. */
export function HeatKey({ max, unit, gaps }) {
  return <div className={styles.key}>
    <span>0</span><i className={styles.ramp} style={{ background: GRADIENT }} />
    <span>{max.toLocaleString(undefined, { maximumFractionDigits: max < 10 ? 1 : 0 })} {unit}</span>
    {gaps && <span><i className={styles.box} style={{ background: HATCH }} />{gaps}</span>}
  </div>
}
