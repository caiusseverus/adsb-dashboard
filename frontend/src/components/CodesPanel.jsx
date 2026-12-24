import { useState } from 'react'
import RadarFitScheduling from './RadarFitScheduling'
import { useRadarCodes } from '../hooks/useRadarCodes'
import { useRadarTracks } from '../hooks/useRadarTracks'
import { describePace, describePins, describeRadarSyncs, describeRadars, describeSearch, describeSpacings, formatRate, searchWord, splitCodes } from '../utils/codesTable'
import { formatAgo } from '../utils/radarList'
import { useRowKeys } from '../hooks/useRowKeys'
import pageStyles from '../pages/RadarPage.module.css'
import styles from './CodesPanel.module.css'
import { TONES } from './RadarTable'
import { codeName } from '../utils/codeName'

function Badge({ tone, title, children }) {
  const colour = TONES[tone]
  return (
    <span className={pageStyles.statusBadge} title={title} style={{ background: `${colour}22`, color: colour, borderColor: `${colour}55` }}>
      {children}
    </span>
  )
}

/** The codes heard. Choosing one shows only its radars in the list and on the map. */
export default function CodesPanel({ selectedIid, onSelectIid, debugMode = false }) {
  const { codes, search, fitScheduling, failed } = useRadarCodes()
  const { radars } = useRadarTracks()
  const [showFolded, setShowFolded] = useState(false)
  const { shown, folded } = splitCodes(codes, selectedIid)
  const rows = showFolded ? codes : shown
  const { keys, rowButton } = useRowKeys((rows ?? []).map(code => code.iid), selectedIid)
  const pace = debugMode && describePace(search)
  const now = Date.now() / 1000
  return (
    <section className={pageStyles.card} data-panel="codes" aria-labelledby="radar-codes-title">
      <div className={pageStyles.cardHeader}>
        <h2 id="radar-codes-title" className={pageStyles.cardTitle}>Codes</h2>
        {codes && <span className={pageStyles.cardSub}>{codes.length} code{codes.length === 1 ? '' : 's'}{pace ? ` · ${pace}` : ''}</span>}
      </div>
      <RadarFitScheduling setting={fitScheduling} search={search} failed={failed} />
      {failed && <div className={pageStyles.empty} role="status">Could not load codes. Retrying.</div>}
      {codes == null ? (
        !failed && <div className={pageStyles.empty}>Loading…</div>
      ) : codes.length === 0 ? (
        <div className={pageStyles.empty}>No codes heard yet.</div>
      ) : (
        <div className={styles.wrap} data-debug={debugMode || undefined}>
          <table className={pageStyles.table}>
            <thead>
              <tr>
                <th>Code</th>
                <th className={styles.rate}>Replies/min</th>
                <th>Aircraft</th>
                <th>Radars</th>
                <th>Sync</th>
                <th className={styles.search}>Search</th>
                <th className={styles.located}>Last located</th>
                {debugMode && <><th>Pulse spacing</th><th>Pins agree</th></>}
              </tr>
            </thead>
            <tbody {...keys}>
              {rows.map(code => {
                const pins = describePins(code)
                const searchState = describeSearch(code, search, now)
                const chosen = code.iid === selectedIid
                // The whole row can be clicked; its button does the same for the keyboard.
                return (
                  <tr key={code.iid} className={chosen ? pageStyles.rowSelected : pageStyles.row} onClick={() => onSelectIid(code.iid)}>
                    <td><button type="button" {...rowButton(code.iid)} className={pageStyles.rowButton} aria-current={chosen ? 'true' : undefined}
                      aria-label={`Show the radars on code ${codeName(code.iid)}`}>{codeName(code.iid)}</button></td>
                    <td className={styles.rate}>{formatRate(code.replies_per_min)}</td>
                    <td>{code.aircraft}</td>
                    <td>{describeRadars(code)}</td>
                    <td className={styles.syncs}>
                      <span>
                        {describeRadarSyncs(code, radars).map(sync => <Badge key={sync.key} tone={sync.tone} title={debugMode ? sync.title : undefined}>{sync.label}</Badge>)}
                      </span>
                    </td>
                    <td className={styles.search} title={debugMode ? searchState.title : undefined}>{debugMode ? searchState.text : searchWord(code)}</td>
                    <td className={styles.located}>{code.last_fit ? formatAgo(code.last_fit, now) : '—'}</td>
                    {debugMode && <><td>{describeSpacings(code)}</td><td style={{ color: TONES[pins.tone] }}>{pins.text}</td></>}
                  </tr>
                )
              })}
            </tbody>
          </table>
          {folded.length > 0 && (
            <button type="button" className={pageStyles.linkButton} onClick={() => setShowFolded(!showFolded)} aria-expanded={showFolded}>
              {showFolded
                ? `Hide the ${folded.length} code${folded.length === 1 ? '' : 's'} with no radar`
                : `Show ${folded.length} code${folded.length === 1 ? '' : 's'} with no radar`}
            </button>
          )}
        </div>
      )}
    </section>
  )
}
