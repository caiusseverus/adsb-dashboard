import { useRadarCodes } from '../hooks/useRadarCodes'
import { useRadarTracks } from '../hooks/useRadarTracks'
import { SYNC_LABELS, summariseOverview } from '../utils/radarOverview'
import pageStyles from '../pages/RadarPage.module.css'

function Stat({ value, label, children }) {
  return (
    <div className={pageStyles.overviewStat}>
      <div className={pageStyles.overviewValue}>{value ?? '—'}</div>
      <div className={pageStyles.overviewLabel}>{label}</div>
      {children && <div className={pageStyles.overviewDetail}>{children}</div>}
    </div>
  )
}

// The page's overview: what is heard, what is found and how it is tracked, and the few radars
// that need a look. onOpenRadar opens one in the Radars panel.
export default function RadarOverview({ onOpenRadar }) {
  const { codes, failed: codesFailed } = useRadarCodes()
  const { radars, failed: radarsFailed } = useRadarTracks()
  const summary = summariseOverview(codes, radars, Date.now() / 1000)
  const unread = [codesFailed && 'the codes', radarsFailed && 'the list of radars'].filter(Boolean)
  const { sync, traffic } = summary
  return (
    <section className={pageStyles.card} data-panel="overview" aria-label="Overview">
      <div className={pageStyles.cardHeader}>
        <div>
          <div className={pageStyles.cardTitle}>Overview</div>
          <div className={pageStyles.sectionLead}>
            Codes and aircraft are counted over the last 5 minutes; radars, pins and sync are as last reported.
          </div>
        </div>
      </div>
      {unread.length > 0 && (
        <div className={pageStyles.overviewNotice} role="status">
          {`${unread.join(' and ')} could not be read just now, so some figures below are from an earlier read or missing.`.replace(/^./, c => c.toUpperCase())}
        </div>
      )}
      <div className={pageStyles.overviewStats}>
        <Stat value={summary.codes?.heard} label="codes heard">
          {summary.codes && `${summary.codes.withRadars} with radars found · ${summary.codes.tentativeOnly} with tentative ones only · ${summary.codes.background} with none`}
          {summary.codes?.silent > 0 && ` · ${summary.codes.silent} more known but not heard in 5 min`}
        </Stat>
        <Stat value={summary.radars?.confirmed} label="confirmed radars">
          {summary.radars && `plus ${summary.radars.tentative} tentative · ${summary.radars.pinned} pinned, ${summary.radars.pinsWithin} of them within 5 km of their fitted place${summary.radars.pinsClear ? ` · ${summary.radars.pinsClear} with fits sitting clear of the pin` : ''}`}
        </Stat>
        <Stat value={sync?.locked} label="radars locked to their sweep">
          {sync && Object.entries(sync).filter(([state]) => state !== 'locked').map(([state, n]) => `${n} ${SYNC_LABELS[state]}`).join(' · ')}
          {traffic && (
            <div title="Sync follows traffic: with few aircraft a radar's sweep is seen too rarely to stay locked, so at night most radars hold or drop out for hours. That is expected, not a fault.">
              {`Their codes hear ${traffic.least}–${traffic.most} aircraft each (median ${traffic.median}).`}
            </div>
          )}
        </Stat>
        <Stat value={codes && radars ? summary.attention.length : null} label={summary.attention.length === 1 ? 'radar needs a look' : 'radars need a look'}>
          Pins the fits disagree with, and radars without a usable fit for a day. Sync is not listed: it follows traffic.
        </Stat>
      </div>
      {summary.attention.length > 0 && (
        <ul className={pageStyles.attentionList}>
          {summary.attention.map(item => (
            <li key={item.id}>
              <button type="button" onClick={() => onOpenRadar(item)} title={`Open radar ${item.label}${item.note ? ` (${item.note})` : ''} in the Radars panel`}>
                <strong>{item.label}</strong>{item.note && <span>{` ${item.note}`}</span>}
              </button>
              <span>{item.texts.join(' ')}</span>
            </li>
          ))}
        </ul>
      )}
    </section>
  )
}
