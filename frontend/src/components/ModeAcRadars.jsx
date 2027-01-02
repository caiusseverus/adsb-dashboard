import { useState } from 'react'
import { reloadModeAc } from '../hooks/useModeAc'
import { closestModeS, MODE_AC_PATH } from '../utils/modeAc'
import { fmtDateTime, formatKm } from '../utils/format'
import { formatPosition, radarLabel, radarPeriod } from '../utils/radarList'
import { requestJson } from '../utils/serverError'
import { confirmAction } from '../utils/confirm'
import page from '../pages/RadarPage.module.css'
import styles from './RadarListPanel.module.css'

const API_BASE = import.meta.env.PROD ? '' : 'http://localhost:8000'
const figure = n => Number.isFinite(n) ? Math.round(n).toLocaleString() : '—'
const period = n => Number.isFinite(n) ? n.toFixed(4) + ' s' : '—'

export function ModeAcStatus({ feed }) {
  const { status, failed, enabled } = feed
  const [busy, setBusy] = useState(false)
  const [message, setMessage] = useState('')

  async function record() {
    if (!await confirmAction({
      title: 'Record a Beast sample?',
      text: 'Replaces data/mode-ac.beast on the server. Records both Mode S and Mode A/C for up to five minutes or 32 MiB.',
      action: 'Record sample',
    })) return
    setBusy(true)
    try {
      await requestJson(API_BASE + MODE_AC_PATH + '/record', 'POST', {}, AbortSignal.timeout(10000))
      setMessage('Sample requested.')
      await reloadModeAc()
    } catch (error) {
      setMessage(error.message)
    } finally {
      setBusy(false)
    }
  }

  return (
    <details className={styles.detail}>
      <summary>
        Mode A/C · {failed ? 'status unavailable' : status.state}
        {status.solving && ' · locating radars'}
        {enabled && !failed && <> · {figure(status.mode_ac_per_s)} replies/s</>}
        {status.recording && ' · recording'}
      </summary>
      {status.reason && <p>{status.reason}</p>}
      <p>Separate splitter feed · {figure(status.mode_s_per_s)} Mode S/s · {figure(status.bytes_per_s / 1024)} KiB/s · {figure(status.duration_s / 60)} min of data</p>
      <p>{figure(status.mode_ac)} Mode A/C · {figure(status.mode_s)} Mode S · {figure(status.malformed)} malformed · {figure(status.dropped)} dropped · {figure(status.resets)} resets</p>
      <p>Collector · {figure(status.cpu_s)} CPU seconds · {figure(status.rss_mb)} MiB peak memory</p>
      {status.last_solve && <p>Last fit · {figure(status.solve_cpu_s)} CPU seconds · {figure(status.solve_rss_mb)} MiB peak memory</p>}
      {status.spacing_enabled && <>
        <p>Interrogation spacing · {status.spacing_solving ? 'locating radars' : status.spacing_collecting
          ? figure(status.spacing_samples) + ' replies retained' : 'waiting for headroom'}</p>
        {status.last_spacing && <p>Last spacing search · {figure(status.spacing_found)} accepted · {figure(status.spacing_cpu_s)} CPU seconds · {figure(status.spacing_rss_mb)} MiB peak memory{status.spacing_limited && ' · search budget reached'}</p>}
        {status.spacing_error && <p role="status">{status.spacing_error}</p>}
        {status.spacing_leads?.length > 0 && <details>
          <summary>{status.spacing_leads.length} unconfirmed spacing leads</summary>
          {status.spacing_leads.map((lead, i) => <p key={i}>{formatPosition(lead.lat, lead.lon)} · {period(lead.period_s)} · {lead.reason}</p>)}
        </details>}
      </>}
      <div className={styles.mapControls}>
        Last solve {fmtDateTime(status.last_solve)}
        <button type="button" disabled={failed || !enabled || busy || status.recording || status.state !== 'collecting'} onClick={record}>
          Record 5 min sample
        </button>
        {status.recorded_bytes > 0 && <span>{(status.recorded_bytes / 1048576).toFixed(1)} MiB recorded</span>}
        <span role="status">{message}</span>
      </div>
    </details>
  )
}

function Evidence({ site, radars, onEdit, onFocus, disabled }) {
  const nearest = closestModeS(site, radars)
  return (
    <div className={styles.detail}>
      <div className={styles.mapControls}>
        <strong>{site.id} · {site.pin ? 'Pinned' : 'Fitted'} · Static site</strong>
        <button type="button" onClick={() => onFocus(site)} disabled={disabled}>Show on map</button>
        <button type="button" onClick={() => onEdit(site)} disabled={disabled}>{site.pin ? 'Edit' : 'Set'} satellite pin</button>
      </div>
      <dl className={styles.facts}>
        {site.pin && <><dt>Pin</dt><dd>{formatPosition(site.pin.lat, site.pin.lon)}</dd></>}
        <dt>Fit {site.method}</dt><dd>{formatPosition(site.lat, site.lon)}</dd>
        <dt>Alternative fit</dt><dd>{site.alt_lat == null ? '—' : formatPosition(site.alt_lat, site.alt_lon)}</dd>
        <dt>Split windows</dt><dd>{site.split_km == null ? '—' : formatKm(site.split_km) + ' apart. This measures agreement between the two halves. Both can be wrong.'}</dd>
        {Array.isArray(site.spacings_ms) && <><dt>Call spacings</dt><dd>{site.spacings_ms.join(', ')} ms</dd></>}
        <dt>Forward / reverse</dt><dd>{site.forward} / {site.reverse}</dd>
        {nearest && <>
          <dt>Nearest Mode S</dt>
          <dd>{radarLabel(nearest.radar)} {nearest.radar.pin?.note} · {formatKm(nearest.km)} · {period(radarPeriod(nearest.radar).seconds)}
            {nearest.km < 5 && <strong> · Possible shared site. Beam timing stays separate.</strong>}
          </dd>
        </>}
      </dl>
      {site.history?.length > 0 && <details>
        <summary>Fit history ({site.history.length})</summary>
        {site.history.map((fit, i) => (
          <p key={i}>{fmtDateTime(fit.last_seen)} · {formatPosition(fit.lat, fit.lon)} · {period(fit.period_s)} · {fit.aircraft} aircraft · {fit.forward} forward / {fit.reverse} reverse</p>
        ))}
      </details>}
    </div>
  )
}

export default function ModeAcRadars({ feed, radars, selected, onSelect, ...actions }) {
  const site = feed.tracks.find(track => track.id === selected)
  return (
    <section aria-label="Mode A/C radars" className={styles.modeAc}>
      <strong>Mode A/C · {feed.tracks.length} static {feed.tracks.length === 1 ? 'site' : 'sites'}</strong>
      {feed.failed && <div className={styles.error} role="status">Could not refresh Mode A/C. Showing the last results.</div>}
      {!feed.tracks.length ? <p>Discovery needs at least 30 minutes of data with enough matched replies.</p> : (
        <div className={styles.modeAcTable}>
          <table className={page.table}>
            <thead><tr><th>Radar</th><th>Position</th><th>Rotation</th><th>Aircraft</th><th>Last observed</th></tr></thead>
            <tbody>
              {feed.tracks.map(track => (
                <tr key={track.id} className={track === site ? page.rowSelected : page.row}
                  onClick={() => onSelect(track === site ? null : track.id)}>
                  <td><button type="button" className={page.rowButton} aria-expanded={track === site}>{track.id} {track.pin_note}</button></td>
                  <td>{track.pin ? 'Pinned' : 'Fitted'} · {formatPosition(track.place.lat, track.place.lon)}</td>
                  <td>{period(track.period_s)}</td><td>{track.aircraft}</td><td>{fmtDateTime(track.last_seen)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
      {site && <Evidence site={site} radars={radars} {...actions} />}
    </section>
  )
}
