import { useState } from 'react'
import { Panel, fmt, utc } from './Panels'
import { MIN_SAMPLES, bandLabels, freshnessTable } from '../../utils/freshness'
import s from './Receiver.module.css'

const names = {
  position: 'Position', altitude: 'Altitude', gs: 'Ground speed', track: 'Track', vertical_rate_fpm: 'Vertical rate',
  heading_deg: 'Heading', airspeed_kts: 'Airspeed', selected_alt: 'Selected altitude', callsign: 'Callsign', squawk: 'Squawk',
}

function Share({ cell, name }) {
  // Half or less has no colour, so that the differences near 100 % can be seen.
  const strength = cell.few || cell.share == null ? 0 : Math.max(0, cell.share - 50) / 50
  return <td className={cell.few ? s.few : undefined} style={{ background: `rgba(84, 204, 187, ${(strength * 0.42).toFixed(2)})` }}
    title={name + ' · ' + fmt(cell.n) + ' samples'}>{fmt(cell.share, 0, '%')}</td>
}

function Table({ group, limits, bands, positionOnly }) {
  const table = freshnessTable(group, bands.length)
  const rows = positionOnly ? table.values.slice(0, 1) : table.values
  const row = (r, label, limit) => <tr key={label} className={limit ? undefined : s.completeRow}>
    <th scope="row">{label}{limit && <small> {limit} s</small>}</th>
    {bands.map((band, i) => <Share key={band} cell={r.bands[i]} name={band}/>)}
    <Share cell={r.all} name="All"/>
    <td>{!limit ? '' : r.age == null ? '—' : fmt(r.age, 1, ' s')}</td>
  </tr>
  return <>
    <div className={s.freshness}>
      <table aria-label="Share of aircraft with an up-to-date value">
        <thead><tr><th scope="col">Up to date within</th>
          {bands.map(band => <th scope="col" key={band}>{band}</th>)}
          <th scope="col">All</th><th scope="col">Typical age</th></tr></thead>
        <tbody>
          {bands.length > 0 && !positionOnly && row(table.complete, 'Complete')}
          {rows.map(r => row(r, names[r.name], limits[r.name]))}
        </tbody>
      </table>
    </div>
    {bands.length > 0 && table.unplaced > 0 && <p>{fmt(table.unplaced, 1, '%')} had no position of their own in the last minute.
      Their distance is not known, so they count under All only.</p>}
  </>
}

export function Completeness({ resource }) {
  const [others, setOthers] = useState(false)
  const { recent, limits_s: limits, bands_nm: edges, position_only: positionOnly } = resource.data ?? {}
  const group = recent?.[others ? 'other' : 'adsb']
  const samples = group?.n.reduce((a, b) => a + b, 0)
  return <Panel title="How complete is the aircraft data?" resource={resource} className={s.wide}
    subtitle={recent && utc(recent.start) + ' to ' + utc(recent.end) + ' UTC · about ' + fmt(samples / recent.samples)
      + ' aircraft at a time' + (recent.samples < recent.expected ? ' · Part of the time' : '')}
    controls={!positionOnly && <select aria-label="Aircraft" value={others ? 'other' : 'adsb'} onChange={e => setOthers(e.target.value === 'other')}>
      <option value="adsb">Aircraft with ADS-B</option><option value="other">Aircraft without ADS-B</option>
    </select>}>
    {!recent ? <p className={s.empty}>Waiting for the first full minute</p>
      : !samples ? <p className={s.empty}>No such aircraft in the air in this time</p>
      : <Table group={group} limits={limits} bands={others ? [] : bandLabels(edges)} positionOnly={positionOnly}/>}
    {recent && samples > 0 && <details className={s.about}><summary>What this shows</summary>
      <p>Every 10 seconds, each airborne aircraft heard in the last 10 seconds is checked. A value is up to date if it was heard
        within the time beside its name. {!positionOnly && !others && 'Complete means that position, altitude, ground speed and track all are. '}
        Typical age is the middle one of all these aircraft; a dash means that half had no value in the last minute.</p>
      {others && <p>These answer radars but do not send their position. What they give depends on what the radars ask.</p>}
      {positionOnly && <p>readsb does not say when it heard the other values.</p>}
      <p>Distant aircraft are heard less well, so more of them lowers the figure under All. Compare the same distance.
        Grey figures rest on fewer than {MIN_SAMPLES} checks. Positions from MLAT are not counted.</p>
    </details>}
  </Panel>
}
