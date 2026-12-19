import { useState } from 'react'
import RadarFitScheduling from './RadarFitScheduling'
import { useRadarCodes } from '../hooks/useRadarCodes'
import { useRadarTracks } from '../hooks/useRadarTracks'
import { describePace, describePins, describeRadarSyncs, describeRadars, describeSearch, describeSpacings, formatRate, splitCodes } from '../utils/codesTable'
import { formatAgo } from '../utils/radarList'
import pageStyles from '../pages/RadarPage.module.css'
import { codeName, codeTitle } from '../utils/codeName'

const TONES = { good: '#3fb950', warn: '#d29922', bad: '#ff7b72', none: '#8b949e' }

function Badge({ tone, title, children }) {
  const colour = TONES[tone]
  return (
    <span className={pageStyles.statusBadge} title={title} style={{ background: `${colour}22`, color: colour, borderColor: `${colour}55` }}>
      {children}
    </span>
  )
}

export default function CodesPanel({ selectedIid, onSelectIid }) {
  const { codes, search, fitScheduling, failed } = useRadarCodes()
  const { radars } = useRadarTracks()
  const [showFolded, setShowFolded] = useState(false)
  const { shown, folded } = splitCodes(codes, selectedIid)
  const rows = showFolded ? codes : shown
  const pace = describePace(search)
  const now = Date.now() / 1000
  return (
    <section className={pageStyles.card} data-panel="codes">
      <div className={pageStyles.cardHeader}>
        <div>
          <div className={pageStyles.cardTitle}>Codes</div>
          <div className={pageStyles.sectionLead}>
            What each interrogator code is hearing and how much of it is understood. A code has no place of its own:
            its radars, listed below, do. Click a code to inspect its timing. Codes with no radar yet are folded
            below the table unless selected, marked or being searched.
          </div>
        </div>
        {codes && (
          <span className={pageStyles.cardSub} title={search?.fit_as_soon_as_eligible === true
            ? 'Worker last reported bypassing fit pacing; it still waits for eligible fresh input'
            : 'The radar search idles between pieces of work in step with how busy the machine is'}>
            {codes.length} code{codes.length === 1 ? '' : 's'}{pace ? ` · ${pace}` : ''}
          </span>
        )}
      </div>
      <RadarFitScheduling setting={fitScheduling} search={search} failed={failed} />
      {failed && <div className={pageStyles.empty} role="status">The codes could not be loaded. Trying again every 30 seconds.</div>}
      {codes == null ? (
        !failed && <div className={pageStyles.empty}>Loading…</div>
      ) : codes.length === 0 ? (
        <div className={pageStyles.empty}>Accumulating DF11 data…</div>
      ) : (
        <div className={pageStyles.tableWrap}>
          <table className={pageStyles.table}>
            <thead>
              <tr>
                <th>Code</th>
                <th title="DF11 replies per minute, over the last 5 minutes">Replies/min</th>
                <th title="Aircraft that replied to this code in the last 5 minutes">Aircraft</th>
                <th title="Radars on this code: found means confirmed by three or more site fits">Radars</th>
                <th title="Each found radar's time between interrogations, from the latest period search">Pulse spacing</th>
                <th title="Radars whose pin is within 5 km of their fitted place">Pins agree</th>
                <th title="Each found radar's sync, by its number; a code with no found radar has nothing to sync to">Sync</th>
                <th title="Where the radar search stands on this code. Hover a cell for its bursts and last search">Search</th>
                <th title="The latest usable site fit of any radar on this code">Last fit</th>
                <th>Mark</th>
              </tr>
            </thead>
            <tbody>
              {rows.map(code => {
                const pins = describePins(code)
                const syncs = describeRadarSyncs(code, radars ?? [])
                const searchState = describeSearch(code, search, now)
                // Every code can be chosen. Until 15 Dec 2026 a code without a live timing state of
                // its own was greyed out here.
                return (
                  <tr
                    key={code.iid}
                    className={code.iid === selectedIid ? pageStyles.rowSelected : pageStyles.row}
                    onClick={() => onSelectIid(code.iid)}
                    tabIndex={0}
                    aria-current={code.iid === selectedIid ? 'true' : undefined}
                    onKeyDown={event => {
                      if (event.target !== event.currentTarget || (event.key !== 'Enter' && event.key !== ' ')) return
                      event.preventDefault()
                      onSelectIid(code.iid)
                    }}
                  >
                    <td className={pageStyles.monoCell} title={codeTitle(code.iid)}>{codeName(code.iid)}</td>
                    <td className={pageStyles.monoCell}>{formatRate(code.replies_per_min)}</td>
                    <td className={pageStyles.monoCell}>{code.aircraft}</td>
                    <td>{describeRadars(code)}</td>
                    <td className={pageStyles.monoCell}>{describeSpacings(code)}</td>
                    <td style={{ color: TONES[pins.tone] }}>{pins.text}</td>
                    <td>
                      <span style={{ display: 'inline-flex', gap: 4, flexWrap: 'wrap' }}>
                        {syncs.map(sync => <Badge key={sync.key} tone={sync.tone} title={sync.title}>{sync.label}</Badge>)}
                      </span>
                    </td>
                    <td title={searchState.title} style={{ color: TONES[searchState.tone], whiteSpace: 'nowrap' }}>{searchState.text}</td>
                    <td title={code.last_fit ? new Date(code.last_fit * 1000).toLocaleString() : undefined}>
                      {code.last_fit ? formatAgo(code.last_fit, now) : '—'}
                    </td>
                    <td style={{ color: code.unresolvable_reason ? TONES.bad : TONES.none }}>
                      {code.unresolvable_reason ? `Unresolvable: ${code.unresolvable_reason}` : '—'}
                    </td>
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
