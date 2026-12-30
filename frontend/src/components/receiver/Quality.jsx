import { memo, useEffect, useState } from 'react'
import { fmt, useHistory } from './Panels'
import { percent, share, signalPattern } from '../../utils/receiverQuality'
import { fmtDateTime } from '../../utils/format'
import s from './Receiver.module.css'

export function useVisibleHistory(url) {
  const [visible, setVisible] = useState(!document.hidden)
  useEffect(() => {
    const sync = () => setVisible(!document.hidden)
    document.addEventListener('visibilitychange', sync)
    return () => document.removeEventListener('visibilitychange', sync)
  }, [])
  return useHistory(visible ? url : null)
}

function Histogram({ q }) {
  const [byte, setByte] = useState(0)
  const count = q.bins[byte]
  const label = 'Byte ' + byte + ' · ' + fmt(count) + ' readings · ' + percent(share(count, q.signal_measured))
  return <div className={s.histogram}>
    <output>{label}</output>
    <svg aria-hidden="true" viewBox="0 0 256 100" preserveAspectRatio="none">
      {q.bins.map((n, i) => {
        const h = n ? Math.max(1, n * 100 / q.signal_dominant) : 0
        return <rect key={i} x={i} width="1" y={100 - h} height={h} fill={i && i < 255 ? 'var(--accent)' : '#f1b953'}/>
      })}
      <line x1={byte + 0.5} x2={byte + 0.5} y2="100" stroke="var(--text)" strokeWidth=".6"/>
    </svg>
    <input type="range" aria-label="Inspect signal byte" aria-valuetext={label} min="0" max="255" value={byte}
      onChange={e => setByte(+e.target.value)} onPointerMove={e => {
        const box = e.currentTarget.getBoundingClientRect()
        setByte(Math.min(255, Math.max(0, Math.floor(256 * (e.clientX - box.left) / box.width))))
      }}/>
    <div className={s.foot}><span>0</span><span>64</span><span>128</span><span>192</span><span>255</span></div>
  </div>
}

const Signal = memo(function Signal({ q }) {
  const n = q.signal_measured
  const mode = q.bins.indexOf(q.signal_dominant)
  return <>
    <dl className={s.qualityStats}>
      <div><dt>Measured</dt><dd>{fmt(n)}</dd></div>
      <div><dt>Missing / invalid</dt><dd>{fmt(q.signal_missing)}</dd></div>
      <div><dt>Byte 0</dt><dd>{percent(share(q.signal_zero, n))}</dd></div>
      <div><dt>Byte 255</dt><dd>{percent(share(q.signal_max, n))}</dd></div>
      <div><dt>Levels used</dt><dd>{fmt(q.signal_levels)} / 256</dd></div>
      <div><dt>Most frequent byte</dt><dd>{n ? mode + ' · ' + percent(share(q.signal_dominant, n)) : '—'}</dd></div>
    </dl>
    <p>{[n + q.signal_missing ? signalPattern(q.bins) : 'Idle · no local messages',
      n > 0 && n < 1000 && 'Sparse sample'].filter(Boolean).join(' · ')}</p>
    {n > 0 && <details><summary>Signal byte histogram</summary>
      <Histogram q={q}/>
      <p>All local Mode S inputs, including rejections. Narrow signal ranges can use fewer levels.
        Byte 255 is the maximum. Its share alone cannot diagnose overload. The strong signal figure uses a separate −3 dBFS threshold.</p>
    </details>}
  </>
})

const Altitude = memo(function Altitude({ q }) {
  if (!q.altitude_available) return <p>Altitude encoding requires the native decoder.</p>
  const total = q.alt25 + q.alt100
  const skip = q.skipped
  return <>
    <dl className={s.qualityStats}>
      <div><dt>Classified reports</dt><dd>{fmt(total)}</dd></div>
      <div><dt>25 ft</dt><dd>{fmt(q.alt25)} · {percent(share(q.alt25, total))}</dd></div>
      <div><dt>100 ft (Gillham)</dt><dd>{fmt(q.alt100)} · {percent(share(q.alt100, total))}</dd></div>
    </dl>
    <p>Skipped · {fmt(skip.absent)} absent · {fmt(skip.metres)} metres · {fmt(skip.invalid)} invalid · {fmt(skip.repaired)} repaired across all formats</p>
    <details><summary>Reports by message type</summary>
      <table aria-label="Barometric reports by downlink format"><thead><tr><th>Type</th><th>25 ft</th><th>100 ft</th><th>100 ft share</th></tr></thead>
        <tbody>{Object.entries(q.formats).map(([df, [a, b]]) => <tr key={df}>
          <th scope="row">DF{df}</th><td>{fmt(a)}</td><td>{fmt(b)}</td><td>{percent(share(b, a + b))}</td>
        </tr>)}</tbody>
      </table>
      <p>Each accepted, uncorrected local barometric report counts once before tracking.
        The transmitted increment cannot establish altitude accuracy or aircraft equipment.</p>
    </details>
  </>
})

export function Quality({ resource, altitude = false }) {
  const q = resource.data
  const stale = q?.ts != null && Date.now() / 1000 - q.ts >= 120
  return <section className={s.quality}>
    <h3>{altitude ? 'Altitude encoding' : 'Signal metadata'}</h3>
    {resource.error && <p role="alert">Could not refresh data. <button onClick={resource.retry}>Retry</button></p>}
    {!q ? !resource.error && <p>Loading…</p>
      : !q.available ? <p>No local raw messages in readsb summaries</p>
      : q.ts == null ? <p>Waiting for first minute</p>
      : <>
        <p>{fmtDateTime(q.ts)} · {q.elapsed} s{q.elapsed < 60 && ' · Partial minute'}{stale && ' · Stale'}</p>
        {altitude ? <Altitude q={q}/> : <Signal q={q}/>}
      </>}
  </section>
}
