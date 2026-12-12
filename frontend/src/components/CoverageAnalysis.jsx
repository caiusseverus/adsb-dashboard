import { useEffect, useMemo, useState } from 'react'
import { coverageSectors, terrainProfile } from '../utils/coverageAnalysis'
import styles from './CoverageAnalysis.module.css'

const metrics = { p95: 'P95', p99: 'P99', median: 'Median', max: 'Maximum' }
const format = n => n == null ? '—' : n.toFixed(1)
const heading = n => String(n).padStart(3, '0') + '°'

function Profile({ terrain, sector }) {
  const [antenna, setAntenna] = useState('10')
  const [target, setTarget] = useState('3000')
  const [refract, setRefract] = useState(false)
  const valid = antenna !== '' && +antenna >= 0 && +antenna <= 1000 &&
    target !== '' && +target > 0 && +target <= 100000
  const profile = useMemo(() => terrainProfile(terrain, sector.bearing, +antenna, refract),
    [terrain, sector.bearing, antenna, refract])
  if (!profile.length) return <p>Turn on Terrain to see the sight line along this bearing.</p>

  const maxRange = profile.at(-1).range
  const reach = profile.findLast(p => p.requiredFt <= +target)
  const ceiling = Math.max(2000, target * 1.5, ...profile.map(p => p.groundFt * 1.1))
  const x = nm => nm / maxRange * 300
  const y = ft => 106 * (1 - ft / ceiling)
  const line = key => profile.map(p => x(p.range) + ',' + y(p[key])).join(' ')
  return <>
    <div className={styles.row}>
      <label>Antenna m AGL <input type="number" min="0" max="1000" value={antenna}
        onChange={e => setAntenna(e.target.value)} /></label>
      <label>Aircraft ft MSL <input type="number" min="1" max="100000" value={target}
        onChange={e => setTarget(e.target.value)} /></label>
      <label><input type="checkbox" checked={refract} onChange={e => setRefract(e.target.checked)} /> 4/3 Earth refraction</label>
    </div>
    {valid ? <>
      <svg viewBox="0 0 300 106" role="img" aria-label={'Terrain and minimum line-of-sight altitude at ' + heading(sector.bearing)}>
        <polygon points={'0,106 ' + line('groundFt') + ' 300,106'} fill="#347d55" />
        <polyline points={line('requiredFt')} fill="none" stroke="#ffbe68" strokeWidth="1.4" />
        <line x2="300" y1={y(target)} y2={y(target)} stroke="#e6edf3" strokeDasharray="4 3" />
        {sector.samples.filter(p => p[2] <= ceiling && p[1] <= maxRange)
          .filter((_, i, arr) => i % Math.ceil(arr.length / 400) === 0)
          .map((p, i) => <circle key={i} cx={x(p[1])} cy={y(p[2])} r="1.3" fill="#63d5ff" />)}
      </svg>
      <div className={styles.axis}><span>0–{Math.round(ceiling).toLocaleString()} ft MSL</span><span>0–{Math.round(maxRange)} nm</span></div>
      <p><span className={styles.amber}>Minimum visible altitude</span> · <span className={styles.cyan}>sector positions</span> · dashed target</p>
      <strong>Furthest visible range {reach ? (reach.range === maxRange ? '≥ ' : '≈ ') + format(reach.range) + ' nm' : 'outside sampled sight lines'}</strong>
      <p>Approximate {refract ? '4/3 Earth' : 'geometric Earth'} model using {terrain.step_nm.toFixed(2)} nm terrain cells. Ocean and missing heights use sea level. Local obstructions and propagation can change reception.</p>
    </> : <p>Use 0–1,000 m for the antenna and 1–100,000 ft for the aircraft.</p>}
  </>
}

export default function CoverageAnalysis({ points, previous, terrain, onEnvelope, days, endDate }) {
  const [metric, setMetric] = useState('p95')
  const [index, setIndex] = useState(0)
  const [overlay, setOverlay] = useState('range')
  const sectors = useMemo(() => coverageSectors(points), [points])
  const before = useMemo(() => previous && coverageSectors(previous), [previous])
  const sector = sectors[index]
  const outlines = useMemo(() => {
    if (overlay === 'off') return []
    const layer = (label, color, data, height = 0) => ({
      label, color, height, points: data.map(s => s.count ? [s.bearing, s[metric]] : null),
    })
    if (overlay === 'source') return [
      layer('Direct', '#5eead4', coverageSectors(points.filter(p => p[8] === 0))),
      layer('MLAT', '#f9a8d4', coverageSectors(points.filter(p => p[8] === 1))),
    ]
    if (overlay === 'bands') return [
      layer('Below 3k', '#80ed99', coverageSectors(points.filter(p => p[2] < 3000)), 1500),
      layer('3–10k', '#ffd166', coverageSectors(points.filter(p => p[2] >= 3000 && p[2] < 10000)), 6500),
      layer('10k+', '#93c5fd', coverageSectors(points.filter(p => p[2] >= 10000)), 25000),
    ]
    const layers = [layer('Current', '#5eead4', sectors)]
    if (before) layers.push(layer('Prior', '#f9a8d4', before))
    return layers
  }, [sectors, before, metric, overlay, points])
  useEffect(() => { onEnvelope(outlines) }, [onEnvelope, outlines])

  return <section className={styles.panel} aria-label="Coverage analysis">
    <div className={styles.row}>
      <strong>Observed range</strong>
      <select aria-label="Range statistic" value={metric} onChange={e => setMetric(e.target.value)}>
        {Object.entries(metrics).map(([value, label]) => <option key={value} value={value}>{label}</option>)}
      </select>
      <select aria-label="Envelope" value={overlay} onChange={e => setOverlay(e.target.value)}>
        <option value="range">Range envelope</option><option value="source">By source</option>
        <option value="bands">By altitude</option><option value="off">Off</option>
      </select>
    </div>
    <div className={styles.row}>
      {outlines.map(o => <span key={o.label} style={{color:o.color}}>━ {o.label}{o.height ? ' ft at ' + o.height + ' ft' : ''}</span>)}
    </div>
    <p>{days}d ending {endDate ? endDate + ' 00:00 UTC' : 'now'}{before && ' vs preceding ' + days + 'd'} · 10° sectors · displayed history only. Traffic patterns and sampling affect range.</p>
    <div className={styles.row}>
      <label>Profile bearing <select value={index} onChange={e => setIndex(+e.target.value)}>
        {sectors.map((s, i) => <option key={i} value={i}>{heading(s.bearing)}</option>)}
      </select></label>
      <strong>{metrics[metric]} {format(sector[metric])} nm</strong>
    </div>
    <p>{sector.count.toLocaleString()} positions · {sector.direct.toLocaleString()} direct · {sector.mlat.toLocaleString()} MLAT</p>
    <Profile sector={sector} terrain={terrain} />
    <p>Range in nm · counts in brackets · <span className={styles.amber}>* under 20 positions</span></p>
    <table>
      <thead><tr><th>Bearing</th><th>Current</th>{before && <><th>Prior</th><th>Δ</th></>}</tr></thead>
      <tbody>{sectors.map((s, i) => {
        const old = before?.[i]
        const delta = s.count && old?.count ? s[metric] - old[metric] : null
        return <tr key={i} className={i === index ? styles.selected : ''}>
          <td><button type="button" aria-pressed={i === index} onClick={() => setIndex(i)}>{heading(s.bearing)}</button></td>
          {[s, old].filter(Boolean).map((entry, j) => <td key={j}>
            {format(entry[metric])} <small>({entry.count})</small>
            {entry.count > 0 && entry.count < 20 && <span className={styles.amber}>*</span>}
          </td>)}
          {before && <td>{delta > 0 ? '+' : ''}{format(delta)}</td>}
        </tr>
      })}</tbody>
    </table>
  </section>
}
