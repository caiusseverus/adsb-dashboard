import { useEffect, useRef, useState } from 'react'
import { useRadarCodes } from '../hooks/useRadarCodes'
import { useRadarTracks } from '../hooks/useRadarTracks'
import { describeSearchNow, radarProgress } from '../utils/radarProgress'
import pageStyles from '../pages/RadarPage.module.css'
import styles from './RadarProgress.module.css'

const FIRST_REPORT_MS = 150_000 // the search reports every 30 s once it runs
const STATE_WORDS = { done: 'Done', now: 'In progress', wait: 'Not started', problem: 'Needs you' }

/** What a new installation is doing to find its first radars. Gone once enough are confirmed. */
export default function RadarProgress({ placed, locating }) {
  const { codes, search, failed } = useRadarCodes()
  const { radars } = useRadarTracks()
  const reported = useRef(false)
  const [late, setLate] = useState(false)
  const [, tick] = useState(0) // so that the report's age is seen to move
  if (search) reported.current = true
  useEffect(() => {
    if (search) { setLate(false); return undefined }
    const timer = setTimeout(() => setLate(true), FIRST_REPORT_MS)
    return () => clearTimeout(timer)
  }, [search == null])

  const steps = radarProgress({ codes, search, radars, placed, locating })
  const shown = steps != null
  useEffect(() => {
    if (!shown) return undefined
    const timer = setInterval(() => tick(n => n + 1), 1000)
    return () => clearInterval(timer)
  }, [shown])
  if (!shown) return null
  const stopped = !search && (reported.current || late)
  const now = describeSearchNow(codes, search, Date.now() / 1000)
  return (
    <section className={pageStyles.card} data-panel="progress" aria-labelledby="radar-progress-title">
      <h2 id="radar-progress-title" className={pageStyles.cardTitle}>Finding your first radars</h2>
      <p className={stopped || failed ? styles.stopped : styles.now}>
        {failed ? 'Could not read the progress. Retrying.'
          : stopped ? 'The radar search has stopped reporting. If this stays, restart the dashboard.'
            : now ?? 'Waiting for the first report from the radar search.'}
      </p>
      <ol className={styles.steps}>
        {steps.map(({ key, label, text, state, share }) => (
          <li key={key} data-state={state}>
            <strong>{label}</strong>
            <span className={styles.state}>{STATE_WORDS[state]}</span>
            <span className={styles.text}>{text}</span>
            {state === 'now' && share != null && (
              <span className={styles.track} role="progressbar" aria-label={label} aria-valuemin={0} aria-valuemax={100} aria-valuenow={Math.round(100 * share)}>
                <i style={{ width: `${100 * share}%` }} />
              </span>
            )}
          </li>
        ))}
      </ol>
      <p className={styles.note}>How long this takes depends on the traffic. A restart begins the collecting again; radars already found are kept.</p>
    </section>
  )
}
