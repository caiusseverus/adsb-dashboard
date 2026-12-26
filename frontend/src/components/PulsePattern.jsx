import { useEffect, useMemo, useRef, useState } from 'react'
import { useWidth } from '../hooks/useWidth'
import {
  colour, describePattern, describePulse, describeWaits, families, gridLayout, laterLine, nth, pulseAfterKey, pulseAt, pulseSound, rhythms, scale,
  shares, slowness, timeline,
} from '../utils/pulsePattern'
import { radarLabel } from '../utils/radarList'
import styles from './PulsePattern.module.css'

const SPAN_MS = 100, SPAN_OF_TWO_MS = 160
const HOPS_HEIGHT = 84, LATER_HEIGHT = 70
const LISTEN_S = 3, SLOW_S = 6
const NAMED = 2 // radars named before the rest are only counted

// The pulses on a time line, each arc a jump to the next one; of two rhythms, the second jumps below the line.
// chosen and onChoose: [which rhythm, which of its pulses].
function Hops({ pattern, chosen, onChoose }) {
  const [ref, width] = useWidth()
  const two = pattern.parts.length === 2, span = two ? SPAN_OF_TWO_MS : SPAN_MS, varies = pattern.kind !== 'steady'
  const { larger, rows: arcs } = useMemo(() => timeline(pattern, span), [pattern, span])
  const x = t => 3 + t / span * (width - 6)
  const base = HOPS_HEIGHT - 4
  const find = event => {
    const box = event.currentTarget.getBoundingClientRect()
    const t = (event.clientX - box.left - 3) / (width - 6) * span
    const rhythm = two && event.clientY - box.top > base ? 1 : 0
    const arc = arcs[rhythm].find(arc => t >= arc.from && t < arc.to)
    onChoose(arc ? [rhythm, arc.i] : null)
  }
  return (
    <div ref={ref}>
      <svg width={width} height={two ? 2 * base : HOPS_HEIGHT} role="img" aria-label={`The waits between the pulses of the first ${span} ms`}
        onPointerMove={find} onPointerDown={find} onPointerLeave={event => { if (event.pointerType === 'mouse') onChoose(null) }}>
        <line className={styles.axis} x1="0" x2={width} y1={base} y2={base} />
        {width > 0 && larger > 1 && arcs.map((own, rhythm) => own.map(({ beat }) => (
          <line key={`${rhythm} ${beat}`} className={styles.beat} x1={x(beat)} x2={x(beat)} y1={base - 7} y2={two ? base + 7 : base + 4} />
        )))}
        {width > 0 && arcs.map((own, rhythm) => own.map(({ i, from, to, share }) => (
          <path key={`${rhythm} ${from}`} className={styles.arc} data-rhythm={rhythm} data-chosen={(chosen?.[0] === rhythm && chosen[1] === i) || undefined}
            d={`M${x(from)},${base} Q${(x(from) + x(to)) / 2},${base + (rhythm ? 1 : -1) * (28 + 2 * (base - 18) * share)} ${x(to)},${base}`} />
        )))}
        {width > 0 && arcs.map((own, rhythm) => [...own.map(arc => arc.from), own.at(-1)?.to ?? 0].map(t => (
          <circle key={`${rhythm} ${t}`} className={styles.pulse} data-rhythm={two ? rhythm : undefined} cx={x(t)} cy={base} r={two ? 2.8 : 2.2} />
        )))}
      </svg>
      <div className={styles.ends}><span>0 ms</span><span>{span} ms</span></div>
      <p className={styles.note}>
        Each arc is the wait to the next pulse{two && ' of the same rhythm'}{varies && `: the ${two ? 'taller' : 'higher'}, the longer`}.
        {larger > 1 && ` Small differences are drawn ${larger} times larger, against the grey marks of a regular beat.`}
      </p>
    </div>
  )
}

// Every pulse of a rhythm, a square each. It works as a slider for the keyboard and screen readers.
function Grid({ gaps, rhythm, label, chosen, onChoose }) {
  const [ref, width] = useWidth()
  const grid = useMemo(() => gridLayout(gaps.length, width), [gaps, width])
  const { columns, cellWidth, cellHeight, height } = grid
  const place = i => ({ x: (i % columns) * cellWidth, y: Math.floor(i / columns) * cellHeight })
  const squares = useMemo(() => shares(gaps).map((share, i) => (
    <rect key={i} x={(i % columns) * cellWidth} y={Math.floor(i / columns) * cellHeight}
      width={Math.max(0, cellWidth - 1)} height={Math.max(0, cellHeight - 1)} rx="1" fill={colour(share, rhythm)} />
  )), [gaps, rhythm, columns, cellWidth, cellHeight])
  const find = event => {
    const box = event.currentTarget.getBoundingClientRect()
    onChoose(pulseAt(grid, gaps.length, event.clientX - box.left, event.clientY - box.top))
  }
  return (
    <div ref={ref} className={styles.grid} role="slider" tabIndex={0} aria-label={label} aria-valuemin={1} aria-valuemax={gaps.length}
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
        {chosen != null && <rect className={styles.chosen} data-rhythm={rhythm} {...place(chosen)} width={Math.max(0, cellWidth - 1)} height={Math.max(0, cellHeight - 1)} rx="1" />}
      </svg>
    </div>
  )
}

function Listen({ pattern, low }) {
  const [playing, setPlaying] = useState(null) // how many times slower, 1 for real speed
  const [failed, setFailed] = useState(false)
  const audio = useRef(null)

  function stop() {
    const context = audio.current
    audio.current = null
    context?.close().catch(() => {})
    setPlaying(null)
  }
  useEffect(() => stop, []) // another radar, or the panel closed

  function play(slower) {
    stop()
    try {
      const seconds = slower > 1 ? SLOW_S : LISTEN_S
      const context = audio.current = new AudioContext()
      const buffer = context.createBuffer(1, seconds * context.sampleRate, context.sampleRate)
      buffer.copyToChannel(pulseSound(pattern.gaps_ms, context.sampleRate, seconds, { low, slower }), 0)
      const source = context.createBufferSource()
      source.buffer = buffer
      source.connect(context.destination)
      source.onended = () => { if (audio.current === context) stop() }
      source.start()
      setPlaying(slower)
      setFailed(false)
    } catch {
      stop()
      setFailed(true)
    }
  }
  const button = (name, slower, speed) => (
    <button type="button" onClick={() => (playing === slower ? stop() : play(slower))}
      title={`The pulses ${speed}${low ? ', the second rhythm lower' : ''}. Their timing is real; the sound itself is made up.`}>{playing === slower ? 'Stop' : name}</button>
  )
  const slow = slowness(pattern)
  return (
    <>
      {button('Listen', 1, 'at real speed')}
      {button('Slow', slow, `${slow} times slower`)}
      {failed && <span role="status">This browser cannot play it.</span>}
    </>
  )
}

function Names({ radars, onOpen }) {
  const [all, setAll] = useState(false)
  const shown = all || radars.length <= NAMED + 1 ? radars : radars.slice(0, NAMED)
  const rest = radars.length - shown.length
  return (
    <>
      {shown.map(({ id, name }, i) => {
        const left = shown.length - 1 - i + (rest > 0)
        return (
          <span key={id}>
            <span className={styles.together}><button type="button" className={styles.link} onClick={() => onOpen(id)}>{name}</button>{left > 1 && ','}</span>
            {left > 0 && (left === 1 ? ' and ' : ' ')}
          </span>
        )
      })}
      {rest > 0 && <button type="button" className={styles.link} onClick={() => setAll(true)}>{rest} others</button>}
    </>
  )
}

// One line for each step at which other radars share a rhythm.
function Shared({ list, radars, onOpen }) {
  const groups = useMemo(() => families(list, radars, radarLabel), [list, radars])
  return groups.map(({ every, radars: found }) => {
    const names = <Names radars={found} onOpen={onOpen} />
    return (
      <p key={every}>
        {every === 1 ? <>Same rhythm as {names}, each at its own speed: the waits grow and shrink in the same order.</>
          : every > 1 ? <>Every {nth(every)} pulse of the rhythm of {names}.</>
            : every < 0 ? <>{names} {found.length === 1 ? 'uses' : 'use'} every {nth(-every)} pulse of this rhythm.</>
              : <>The rhythm of {names}, in another order.</>}
      </p>
    )
  })
}

// The radars that interleave this rhythm with another, or the same two.
function Mixes({ pattern, radars, onOpen }) {
  const found = useMemo(() => families(pattern.mixes.map(({ id }) => ({ id, every: 1 })), radars, radarLabel)[0]?.radars, [pattern, radars])
  if (!found) return null
  return (
    <p>
      <Names radars={found} onOpen={onOpen} /> {found.length === 1 ? 'interleaves' : 'interleave'} {pattern.parts.length === 2 ? 'the same two rhythms' : 'this rhythm with another'}.
    </p>
  )
}

function Drawing({ pattern, radars, onOpen }) {
  const { gaps_ms: gaps, kind, parts } = pattern
  const list = useMemo(() => rhythms(pattern), [pattern])
  const [picked, setPicked] = useState(null)
  const chosen = picked && picked[1] < list[picked[0]]?.gaps.length ? picked : null
  const two = list.length === 2
  const varies = kind !== 'steady'
  const squares = varies && gaps.length > pattern.turns_ms.length // a few waits in turn are said in words
  return (
    <>
      <Hops pattern={pattern} chosen={varies ? chosen : null} onChoose={setPicked} />
      {squares && list.map((rhythm, k) => {
        const own = chosen?.[0] === k ? chosen[1] : null
        return (
          <div key={k}>
            {two && <h5 className={styles.rhythm} data-rhythm={k}>{k ? 'Second' : 'First'} rhythm</h5>}
            {two && (parts[k].shared.length ? <Shared list={parts[k].shared} radars={radars} onOpen={onOpen} />
              : <p>No radar heard here has this one by itself.</p>)}
            <Grid gaps={rhythm.gaps} rhythm={k} label={two ? `Pulse of the ${k ? 'second' : 'first'} rhythm` : 'Pulse'} chosen={own} onChoose={i => setPicked(i == null ? null : [k, i])} />
            <div className={styles.scale}><span>{Math.min(...rhythm.gaps).toFixed(2)} ms</span><i style={{ background: scale(k) }} /><span>{Math.max(...rhythm.gaps).toFixed(2)} ms</span></div>
            <p className={styles.note}>{own == null ? 'One square for each pulse. Point at one, or tap it.' : describePulse(rhythm.gaps, own)}</p>
          </div>
        )
      })}
    </>
  )
}

// How long after a pulse others come: where the line peaks, a wait ends, or several together.
function Later({ waits }) {
  const [ref, width] = useWidth()
  const { path, end } = useMemo(() => laterLine(waits, width, LATER_HEIGHT), [waits, width])
  return (
    <div ref={ref}>
      <svg width={width} height={LATER_HEIGHT + 16} role="img" aria-label={`How often another pulse comes so long after one, up to ${end} ms`}>
        <line className={styles.axis} x1="0" x2={width} y1={LATER_HEIGHT - 0.5} y2={LATER_HEIGHT - 0.5} />
        {width > 0 && <path className={styles.later} d={path} />}
        {[0, 1, 2, 3, 4].map(k => (
          <text key={k} className={styles.at} x={k * width / 4} y={LATER_HEIGHT + 13} textAnchor={k === 0 ? 'start' : k === 4 ? 'end' : 'middle'}>{k * end / 4}{k === 4 && ' ms'}</text>
        ))}
      </svg>
      <p className={styles.note}>How long after one pulse the next ones come, from its latest {waits.pulses} pulses. Each peak is one wait, or several in a row. The wider a peak, the more they vary.</p>
    </div>
  )
}

/** The pulse pattern of one radar: its /api/radar/tracks/{id}/pulses as useEachMinute gives it. Give it a key of the radar. */
export default function PulsePattern({ data: pattern, failed, radars, onOpen }) {
  const complete = pattern?.state === 'complete'
  const low = useMemo(() => (complete && pattern.parts.length === 2 ? rhythms(pattern)[1].pulses : undefined), [complete, pattern])
  return (
    <section className={styles.pattern} aria-label="Pulse pattern">
      <div className={styles.head}>
        <h4>Pulse pattern</h4>
        {complete && <Listen pattern={pattern} low={low} />}
      </div>
      {!pattern && <p role="status">{failed ? 'Could not load. Retrying.' : 'Loading…'}</p>}
      {pattern?.state === 'none' && <p>{describeWaits(pattern.waits).join(' ')}</p>}
      {pattern?.waits?.later && <Later waits={pattern.waits} />}
      {pattern?.state === 'learning' && <p>Repeats every {(pattern.cycle_ms / 1000).toFixed(2)} s. Still learning its pulses.</p>}
      {complete && <><p>{describePattern(pattern)}.</p><Drawing pattern={pattern} radars={radars} onOpen={onOpen} /></>}
      {pattern && !low && pattern.parts.map((part, k) => <Shared key={k} list={part.shared} radars={radars} onOpen={onOpen} />)}
      {pattern && <Mixes pattern={pattern} radars={radars} onOpen={onOpen} />}
    </section>
  )
}
