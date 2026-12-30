import { useState } from 'react'
import Dialog from '../components/Dialog'
import { RequestState } from '../components/RequestState'
import { candidates } from '../utils/commbHistory'
import { useResource } from '../utils/useResource'
import s from './CommBExamples.module.css'

const fields = {
  gs: ['Ground speed', 'kt'], track: ['Ground track', '°'], baro_rate: ['Barometric rate', 'ft/min'],
  ias: ['Indicated airspeed', 'kt'], tas: ['True airspeed', 'kt'],
  nav_altitude_mcp: ['MCP altitude', 'ft'], nav_altitude_fms: ['FMS altitude', 'ft'], nav_qnh: ['QNH', 'hPa'],
  roll: ['Roll', '°'], track_rate: ['Track rate', '°/s'], magnetic_heading: ['Magnetic heading', '°'],
  mach: ['Mach'], inertial_rate: ['Inertial rate', 'ft/min'], advertised_count: ['Registers advertised'],
  met_source: ['Weather source'], wind_speed: ['Wind speed', 'kt'], wind_direction: ['Wind direction', '°'],
  oat: ['Air temperature', '°C'], static_pressure: ['Static pressure', 'hPa'],
  turbulence: ['Turbulence code'], humidity: ['Humidity', '%'],
}
const number = new Intl.NumberFormat('en-GB', { maximumFractionDigits: 3 })
const stamp = ts => new Date(ts * 1000).toISOString().slice(11, 23)
const comparable = candidate => Object.keys(candidate.differences).length > 0
const hasEvidence = example => example.candidates.some(comparable)

function Comparison({ example, maxAge }) {
  const { candidates: options, adsb, tied } = example
  const keys = Object.keys(fields).filter(k => options.some(c => c.fields[k] != null))
  const compared = keys.filter(k => adsb[k])
  const other = keys.filter(k => !adsb[k])
  const winner = options.find(c => c.top)
  return <>
    <div className={s.result}>
      <h3>{tied ? 'Tied for first' : 'Decoder chose BDS ' + candidates[winner.id][0]}</h3>
      <span>DF{example.df} · {stamp(example.ts)} UTC</span>
    </div>
    <p>{options.map(c => candidates[c.id].join(' ')).join('  /  ')}</p>
    <div className={s.scroll}>
      <table aria-label="Candidate scores and independent ADS-B observations">
        <thead><tr>
          <th scope="col">Field</th>
          {options.map(c => <th key={c.id} scope="col" className={c.top ? s.top : undefined}>
            BDS {candidates[c.id][0]}<small>{c.top ? tied ? 'Tied' : 'Winner' : 'Alternative'}</small>
          </th>)}
          <th scope="col">ADS-B<small>DF17</small></th>
        </tr></thead>
        <tbody>
          <tr className={s.score}><th scope="row">Score</th>{options.map(c => <td key={c.id}>{c.score}</td>)}<td>—</td></tr>
          {[...compared, ...other].map(key => {
            const [label, unit] = fields[key]
            const ref = adsb[key]
            return <tr key={key}>
              <th scope="row">{label}{unit && <small>{unit}</small>}</th>
              {options.map(c => {
                const delta = c.differences[key]
                return <td key={c.id}>{c.fields[key] == null ? '—' : number.format(c.fields[key])}
                  {delta != null && <small className={s.delta}>Δ {delta > 0 && '+'}{number.format(delta)}</small>}
                </td>
              })}
              <td>{ref ? <>{number.format(ref.value)}<small>TC{ref.tc}<br />{number.format(ref.age_s)} s earlier</small></> : '—'}</td>
            </tr>
          })}
        </tbody>
      </table>
    </div>
    {!compared.length && <p className={s.empty}>No comparable ADS-B field was received in the preceding {maxAge} seconds.</p>}
    <p>Δ is the candidate value minus the same aircraft’s ADS-B value. Track uses the shortest angle.
      Only uncorrected local DF17 velocity and target state reports up to {maxAge} seconds earlier qualify.</p>
    <p>A dash means no comparable value. Ground track and magnetic heading are different measurements.
      The comparison does not change the decoder’s decision. Scores are heuristic, not probabilities.</p>
  </>
}

function SampleList({ data }) {
  const rows = data.examples
  const [index, setIndex] = useState(() => Math.max(0, rows.findIndex(hasEvidence)))
  if (!data.available) return <p>Inspection requires the updated native decoder and local Comm-B collection.</p>
  if (!rows.length) return <p>No samples match this pair, format and interval. Only the last {data.retention_s / 60} minutes are kept in memory. Try a more recent interval or another pair.</p>
  return <>
    <label className={s.picker}>Sampled reply · {index + 1} of {rows.length}
      <select value={index} onChange={event => setIndex(Number(event.target.value))}>
        {rows.map((row, i) => <option key={i} value={i}>
          {stamp(row.ts)} UTC · DF{row.df} · {row.tied ? 'Tie' : 'Winner'}{hasEvidence(row) ? ' · ADS-B' : ''}
        </option>)}
      </select>
    </label>
    <Comparison example={rows[index]} maxAge={data.max_age_s} />
  </>
}

export default function CommBExamples({ selection, onClose }) {
  const resource = useResource('/api/commb/examples?' + new URLSearchParams(selection))
  const pair = selection.pair.split('-').map(id => candidates[id][0]).join(' × ')
  return <Dialog label="Inspect examples" onClose={onClose} className={s.drawer}>
    <div className={s.header}>
      <h2>Inspect examples · {pair}</h2>
      <button type="button" onClick={onClose}>Close</button>
    </div>
    <div className={s.body}>
      <RequestState resource={resource} name="examples" />
      {resource.data && <SampleList data={resource.data} />}
    </div>
  </Dialog>
}
