import { useEffect, useMemo, useRef, useState } from 'react'
import { useWidth } from '../hooks/useWidth'
import {
  SCALE, colour, describePattern, describePulse, families, gridLayout, hops, pulseAfterKey, pulseAt, pulseSound, shares,
} from '../utils/pulsePattern'
import { radarLabel } from '../utils/radarList'
import styles from './PulsePattern.module.css'

const SPAN_MS = 100
const HOPS_HEIGHT = 84
const LISTEN_S = 3
const NAMED = 2 // radars named before the rest are only counted

// The pulses on a time line, each arc a jump to the next one.
function Hops({ gaps, chosen, onChoose }) {
  const [ref, width] = useWidth()
  const arcs = useMemo(() => hops(gaps, SPAN_MS), [gaps])
  const x = t => 3 + t / SPAN_MS * (width - 6)
  const base = HOPS_HEIGHT - 4
  const find = event => {
    const t = (event.clientX - event.currentTarget.getBoundingClientRect().left - 3) / (width - 6) * SPAN_MS
    onChoose(arcs.find(arc => t >= arc.from && t < arc.to)?.i ?? null)
  }
  return (
    <div ref={ref}>
      <svg width={width} height={HOPS_HEIGHT} role="img" aria-label={`The waits between the pulses of the first ${SPAN_MS} ms`}
        onPointerMove={find} onPointerDown={find} onPointerLeave={event => { if (event.pointerType === 'mouse') onChoose(null) }}>
        <line className={styles.axis} x1="0" x2={width} y1={base} y2={base} />
        {width > 0 && arcs.map(({ i, from, to, share }) => (
          <path key={from} className={styles.arc} data-chosen={i === chosen || undefined}
            d={`M${x(from)},${base} Q${(x(from) + x(to)) / 2},${base - 28 - 2 * (base - 18) * share} ${x(to)},${base}`} />
        ))}
        {width > 0 && [...arcs.map(arc => arc.from), arcs.at(-1)?.to ?? 0].map(t => <circle key={t} className={styles.pulse} cx={x(t)} cy={base} r="2.2" />)}
      </svg>
      <div className={styles.ends}><span>0 ms</span><span>{SPAN_MS} ms</span></div>
    </div>
  )
}

// Every pulse of the repeat, a square each. It works as a slider for the keyboard and screen readers.
function Grid({ gaps, chosen, onChoose }) {
  const [ref, width] = useWidth()
  const grid = useMemo(() => gridLayout(gaps.length, width), [gaps, width])
  const { columns, cellWidth, cellHeight, height } = grid
  const place = i => ({ x: (i % columns) * cellWidth, y: Math.floor(i / columns) * cellHeight })
  const squares = useMemo(() => shares(gaps).map((share, i) => (
    <rect key={i} x={(i % columns) * cellWidth} y={Math.floor(i / columns) * cellHeight}
      width={Math.max(0, cellWidth - 1)} height={Math.max(0, cellHeight - 1)} rx="1" fill={colour(share)} />
  )), [gaps, columns, cellWidth, cellHeight])
  const find = event => {
    const box = event.currentTarget.getBoundingClientRect()
    onChoose(pulseAt(grid, gaps.length, event.clientX - box.left, event.clientY - box.top))
  }
  return (
    <div ref={ref} className={styles.grid} role="slider" tabIndex={0} aria-label="Pulse" aria-valuemin={1} aria-valuemax={gaps.length}
      aria-valuenow={(chosen ?? 0) + 1} aria-valuetext={describePulse(gaps, chosen ?? 0)}
      onKeyDown={event => {
        const next = pulseAfterKey(event.key, chosen, gaps.length, columns)
        if (next == null) return
        event.preventDefault()
        onChoose(next)
      }}>
      <svg width={width} height={height} aria-hidden="true" onPointerMove={find} onPointerDown={find}
        onPointerLeave={event => { if (event.pointerType === 'mouse') onChoose(null) }}>
        {squares}
        {chosen != null && <rect className={styles.chosen} {...place(chosen)} width={Math.max(0, cellWidth - 1)} height={Math.max(0, cellHeight - 1)} rx="1" />}
      </svg>
    </div>
  )
}

function Listen({ gaps }) {
  const [playing, setPlaying] = useState(false)
  const [failed, setFailed] = useState(false)
  const audio = useRef(null)

  function stop() {
    const context = audio.current
    audio.current = null
    context?.close().catch(() => {})
    setPlaying(false)
  }
  useEffect(() => stop, []) // another radar, or the panel closed

  function play() {
    try {
      const context = audio.current = new AudioContext()
      const buffer = context.createBuffer(1, LISTEN_S * context.sampleRate, context.sampleRate)
      buffer.copyToChannel(pulseSound(gaps, context.sampleRate, LISTEN_S), 0)
      const source = context.createBufferSource()
      source.buffer = buffer
      source.connect(context.destination)
      source.onended = () => { if (audio.current === context) stop() }
      source.start()
      setPlaying(true)
      setFailed(false)
    } catch {
      stop()
      setFailed(true)
    }
  }
  return (
    <>
      <button type="button" onClick={playing ? stop : play}
        title="The pulses at real speed. Their timing is real; the tapping sound is made up.">{playing ? 'Stop' : 'Listen'}</button>
      {failed && <span role="status">This browser cannot play it.</span>}
    </>
  )
}

function Names({ radars, onOpen }) {
  const [all, setAll] = useState(false)
  const shown = all || radars.length <= NAMED + 1 ? radars : radars.slice(0, NAMED)
  const rest = radars.length - shown.length
  return shown.map(({ id, name }, i) => (
    <span key={id}>
      {i > 0 && (i === shown.length - 1 && !rest ? ' and ' : ', ')}
      <button type="button" className={styles.link} onClick={() => onOpen(id)}>{name}</button>
      {i === shown.length - 1 && rest > 0 && <> and <button type="button" className={styles.link} onClick={() => setAll(true)}>{rest} others</button></>}
    </span>
  ))
}

function Family({ pattern, radars, onOpen }) {
  const { same, mixes, mixedInto } = useMemo(() => families(pattern, radars, radarLabel), [pattern, radars])
  const names = list => <Names radars={list} onOpen={onOpen} />
  return (
    <>
      {same.length > 0 && <p>Same rhythm as {names(same)}, each at its own speed: the waits grow and shrink in the same order, by the same percentages.</p>}
      {same.length === 0 && mixes.length === 2 && <p>Takes turns between two rhythms: one shared with {names(mixes[0])}; the other with {names(mixes[1])}. Each radar has its own speed.</p>}
      {same.length === 0 && mixes.length === 1 && <p>Every second pulse follows the same rhythm as {names(mixes[0])}, at its own speed.</p>}
      {mixedInto.length > 0 && <p>{names(mixedInto)} {mixedInto.length === 1 ? 'uses' : 'use'} this rhythm for every second pulse.</p>}
    </>
  )
}

function Drawing({ pattern }) {
  const { gaps_ms: gaps, kind } = pattern
  const [picked, setPicked] = useState(null)
  const chosen = picked < gaps.length ? picked : null
  const varies = kind !== 'steady'
  return (
    <>
      <Hops gaps={gaps} chosen={varies ? chosen : null} onChoose={setPicked} />
      <p className={styles.note}>Each arc is the wait to the next pulse{varies && ': the higher, the longer'}.</p>
      {varies && (
        <>
          <Grid gaps={gaps} chosen={chosen} onChoose={setPicked} />
          <div className={styles.scale}><span>{Math.min(...gaps).toFixed(2)} ms</span><i style={{ background: SCALE }} /><span>{Math.max(...gaps).toFixed(2)} ms</span></div>
          <p className={styles.note}>{chosen == null ? 'One square for each pulse. Point at one, or tap it.' : describePulse(gaps, chosen)}</p>
        </>
      )}
    </>
  )
}

/** The pulse pattern of one radar: its /api/radar/tracks/{id}/pulses as useEachMinute gives it. Give it a key of the radar. */
export default function PulsePattern({ data: pattern, failed, radars, onOpen }) {
  return (
    <section className={styles.pattern} aria-label="Pulse pattern">
      <div className={styles.head}>
        <h4>Pulse pattern</h4>
        {pattern?.state === 'complete' && <Listen gaps={pattern.gaps_ms} />}
      </div>
      {!pattern && <p role="status">{failed ? 'Could not load. Retrying.' : 'Loading…'}</p>}
      {pattern?.state === 'none' && <p>No repeating pattern found yet.</p>}
      {pattern?.state === 'learning' && <p>Repeats every {(pattern.cycle_ms / 1000).toFixed(2)} s. Still learning its pulses.</p>}
      {pattern?.state === 'complete' && <><p>{describePattern(pattern)}.</p><Drawing pattern={pattern} /></>}
      {pattern && <Family pattern={pattern} radars={radars} onOpen={onOpen} />}
    </section>
  )
}
