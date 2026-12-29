import { useEffect, useMemo, useState } from 'react'
import { coverageSectors, terrainProfile } from '../utils/coverageAnalysis'
import { ADSB, MLAT, TEXT } from '../utils/theme'
import styles from './CoverageAnalysis.module.css'

const metrics = { p95: '95th percentile', p99: '99th percentile', median: 'Median', max: 'Maximum' }
const FEET_PER_M = 1 / 0.3048
const format = n => n == null ? '—' : n.toFixed(1)

function Profile({ terrain, sector, loadTerrain }) {
  const [antenna, setAntenna] = useState('33')
  const [target, setTarget] = useState('3000')
  const [refract, setRefract] = useState(false)
  const valid = antenna !== '' && +antenna >= 0 && +antenna <= 3280 &&
    target !== '' && +target > 0 && +target <= 100000
  const profile = useMemo(() => terrainProfile(terrain, sector.bearing, antenna / FEET_PER_M, refract),
    [terrain, sector.bearing, antenna, refract])
  if (!profile.length) return loadTerrain ? <button type="button" onClick={loadTerrain}>Load terrain</button> : null

  const maxRange = profile.at(-1).range
  const reach = profile.findLast(p => p.requiredFt <= +target)
  const ceiling = Math.max(2000, target * 1.5, ...profile.map(p => p.groundFt * 1.1))
  const x = nm => nm / maxRange * 300
  const y = ft => 106 * (1 - ft / ceiling)
  const line = key => profile.map(p => x(p.range) + ',' + y(p[key])).join(' ')
  return <>
    <div className={styles.row}>
      <label>Antenna height above ground (ft) <input type="number" min="0" max="3280" value={antenna}
        onChange={e => setAntenna(e.target.value)} /></label>
      <label>Aircraft altitude (ft) <input type="number" min="1" max="100000" value={target}
        onChange={e => setTarget(e.target.value)} /></label>
      <label><input type="checkbox" checked={refract} onChange={e => setRefract(e.target.checked)} /> Include refraction</label>
    </div>
    {valid ? <>
      <svg viewBox="0 0 300 106" role="img" aria-label={'Terrain and lowest visible altitude at ' + sector.label}>
        <polygon points={'0,106 ' + line('groundFt') + ' 300,106'} fill="#347d55" />
        <polyline points={line('requiredFt')} fill="none" stroke="#ffbe68" strokeWidth="1.4" />
        <line x2="300" y1={y(target)} y2={y(target)} stroke={TEXT} strokeDasharray="4 3" />
        {sector.samples.filter(p => p[2] <= ceiling && p[1] <= maxRange)
          .filter((_, i, arr) => i % Math.ceil(arr.length / 400) === 0)
          .map((p, i) => <circle key={i} cx={x(p[1])} cy={y(p[2])} r="1.3" fill="#63d5ff" />)}
      </svg>
      <div className={styles.axis}><span>0–{Math.round(ceiling).toLocaleString()} ft</span><span>0–{Math.round(maxRange)} nm</span></div>
      <p><span className={styles.amber}>Lowest visible altitude</span> · <span className={styles.cyan}>recorded positions</span> · dashed: aircraft altitude</p>
      <strong>{reach ? `Furthest visible: ${reach.range === maxRange ? 'over ' : ''}${format(reach.range)} nm` : 'Not visible'}</strong>
      <p>Estimate from terrain only. Buildings and trees are not included.</p>
    </> : <p>Antenna: 0–3,280 ft. Aircraft: 1–100,000 ft.</p>}
  </>
}

// `history` and `previous` are answers from /api/coverage/points, with the counts of every match.
export default function CoverageAnalysis({ history, previous, terrain, loadTerrain, onEnvelope, days, endDate }) {
  const [metric, setMetric] = useState('p95')
  const [index, setIndex] = useState(0)
  const [overlay, setOverlay] = useState('range')
  const sectors = useMemo(() => coverageSectors(history.points, history.sectors), [history])
  const before = useMemo(() => previous && coverageSectors(previous.points, previous.sectors), [previous])
  const sector = sectors[index]
  const outlines = useMemo(() => {
    if (overlay === 'off') return []
    const layer = (label, color, data, height = 0) => ({
      label, color, height, points: data.map(s => s[metric] == null ? null : [s.bearing, s[metric]]),
    })
    // rowTest does for the server's counts what pointTest does for the positions.
    const part = (pointTest, rowTest) => coverageSectors(history.points.filter(pointTest), history.sectors?.filter(rowTest))
    if (overlay === 'source') return [
      layer('ADS-B', ADSB, part(p => !p[8], row => !row[1])),
      layer('MLAT', MLAT, part(p => p[8], row => row[1])),
    ]
    if (overlay === 'bands') return [
      layer('Below 3,000 ft', '#80ed99', part(p => p[2] < 3000, row => row[2] === 0), 1500),
      layer('3,000–10,000 ft', '#ffd166', part(p => p[2] >= 3000 && p[2] < 10000, row => row[2] === 1), 6500),
      layer('Above 10,000 ft', '#93c5fd', part(p => p[2] >= 10000, row => row[2] === 2), 25000),
    ]
    const layers = [layer('Current', '#5eead4', sectors)]
    if (before) layers.push(layer('Previous', '#f9a8d4', before))
    return layers
  }, [sectors, before, metric, overlay, history])
  useEffect(() => { onEnvelope(outlines) }, [onEnvelope, outlines])

  return <section className={styles.panel} aria-label="Coverage analysis">
    <div className={styles.row}>
      <strong>Observed range</strong>
      <select aria-label="Range statistic" value={metric} onChange={e => setMetric(e.target.value)}>
        {Object.entries(metrics).map(([value, label]) => <option key={value} value={value}>{label}</option>)}
      </select>
      <select aria-label="Outline" value={overlay} onChange={e => setOverlay(e.target.value)}>
        <option value="range">Outline: all</option><option value="source">Outline: by source</option>
        <option value="bands">Outline: by altitude</option><option value="off">Outline: off</option>
      </select>
    </div>
    <div className={styles.row}>
      {outlines.map(o => <span key={o.label} style={{color:o.color}}>━ {o.label}</span>)}
    </div>
    <p>{days === 1 ? 'Last 24 hours' : `Last ${days} days`}{endDate && ` to ${endDate} 00:00 UTC`}{before &&
      `, compared with the ${days === 1 ? '24 hours' : days + ' days'} before`}. Range also depends on where aircraft fly.</p>
    <div className={styles.row}>
      <label>Direction <select value={index} onChange={e => setIndex(+e.target.value)}>
        {sectors.map((s, i) => <option key={i} value={i}>{s.label}</option>)}
      </select></label>
      <strong>{metrics[metric]} {format(sector[metric])} nm</strong>
    </div>
    <p>{sector.count.toLocaleString()} positions · {sector.direct.toLocaleString()} ADS-B · {sector.mlat.toLocaleString()} MLAT</p>
    <Profile sector={sector} terrain={terrain} loadTerrain={loadTerrain} />
    <p>Range in nm (positions) · <span className={styles.amber}>* fewer than 20</span></p>
    <table>
      <thead><tr><th>Direction</th><th>Current</th>{before && <><th>Previous</th><th>Change</th></>}</tr></thead>
      <tbody>{sectors.map((s, i) => {
        const old = before?.[i]
        const delta = s[metric] != null && old?.[metric] != null ? s[metric] - old[metric] : null
        return <tr key={i} className={i === index ? styles.selected : ''}>
          <td><button type="button" aria-pressed={i === index} onClick={() => setIndex(i)}>{s.label}</button></td>
          {[s, old].filter(Boolean).map((entry, j) => <td key={j}>
            {format(entry[metric])} <small>({entry.count.toLocaleString()})</small>
            {entry[metric] != null && (metric === 'max' ? entry.count : entry.samples.length) < 20 && <span className={styles.amber}>*</span>}
          </td>)}
          {before && <td>{delta > 0 ? '+' : ''}{format(delta)}</td>}
        </tr>
      })}</tbody>
    </table>
  </section>
}
