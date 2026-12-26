// A radar's repeating pulse pattern, as /api/radar/tracks/{id}/pulses gives it: words, shapes and sound.

const ms = value => value.toFixed(2)
const mean = values => values.reduce((sum, value) => sum + value, 0) / values.length

/** Pulses a second, or null while the pattern does not tell. */
export function pulseRate(pattern) {
  const order = pattern?.waits?.order_ms
  if (order?.length) return Math.round(1000 / mean(order))
  return pattern?.pulses ? Math.round(1000 * pattern.pulses / pattern.cycle_ms) : null
}

// The two lengths of wait in a pattern that has two, short first.
function twoWaits(gaps) {
  const sorted = [...gaps].sort((a, b) => a - b)
  let at = 1
  for (let i = 1; i < sorted.length; i++) if (sorted[i] - sorted[i - 1] > sorted[at] - sorted[at - 1]) at = i
  return [mean(sorted.slice(0, at)), mean(sorted.slice(at))]
}

const COUNT = ['', '', 'Two', 'Three', 'Four', 'Five', 'Six']

const waitsInTurn = turns => (turns.length === 2
  ? `Alternating, about ${ms(turns[0])} ms, then ${ms(turns[1])} ms`
  : `${COUNT[turns.length]} waits in turn, about ${turns.slice(0, -1).map(ms).join(', ')} and ${ms(turns.at(-1))} ms`)

export function describePattern({ kind, gaps_ms: gaps, turns_ms: turns, cycle_ms: cycle, parts }) {
  if (kind === 'steady') return `Steady, every ${ms(cycle / gaps.length)} ms`
  if (gaps.length === turns.length) return waitsInTurn(turns)
  const repeat = `${gaps.length} pulses, repeating every ${ms(cycle / 1000)} s`
  if (parts.length === 2) return `Two rhythms, interleaved pulse by pulse. ${repeat}`
  if (kind === 'turns') return `${waitsInTurn(turns)}. ${repeat}`
  if (kind === 'irregular') return `Irregular, ${ms(Math.min(...gaps))} to ${ms(Math.max(...gaps))} ms apart. ${repeat}`
  const [short, long] = twoWaits(gaps)
  return `Two waits, about ${ms(short)} and ${ms(long)} ms, in a fixed order. ${repeat}`
}

const andLast = words => (words.length > 1 ? `${words.slice(0, -1).join(', ')} and ${words.at(-1)}` : words[0])

// The waits in turn, those alike counted together: 2.73, 7.96, 7.96, 7.96 is one of 2.73 and three of 7.96.
function inOrder(order) {
  if (order.length === 1) return `One pulse about every ${ms(order[0])} ms`
  if (order.length === 2) return waitsInTurn(order)
  const runs = []
  for (const wait of order) runs.at(-1)?.wait === wait ? runs.at(-1).count++ : runs.push({ wait, count: 1 })
  return `Waits in a fixed order, over and over: ${andLast(runs.map(({ wait, count }) => `${(COUNT[count] || 'One').toLowerCase()} of ${ms(wait)}`))} ms`
}

/** The spacing of a radar without a repeating pattern, in sentences: the waits of /api/radar/tracks/{id}/pulses. */
export function describeWaits(waits) {
  if (!waits) return ['No repeating pattern found yet.']
  const { state, order_ms: order, adds_up: addsUp, up_to_us: upTo } = waits
  if (state === 'few') return ['Too few pulses heard in the last ten minutes to describe its pattern.']
  const first = state === 'looking' ? 'Still looking for a repeating pattern.' : 'Does not repeat exactly.'
  if (!order) return [first]
  if (!order.length) return [first, 'Its waits are irregular, in no clear order. Another radar’s pulses may be mixed in.']
  const amount = addsUp == null ? 'How much the waits vary is not clear yet.'
    : addsUp ? `Each wait is up to about ${upTo} µs longer or shorter, at random. These differences add up, so it keeps no beat.`
      : `Each pulse comes up to about ${upTo} µs early or late, at random, but the beat behind it stays even.`
  return [first, `${inOrder(order)}.`, amount]
}

/** When pulses follow one another, as a line from 0 to 1 at each step of the width: { path, end }. end: the last ms. */
export function laterLine({ later, bin_ms: bin }, width, height) {
  const most = Math.max(...later, 1), step = width / later.length
  return { end: later.length * bin, path: later.map((n, i) => `${i ? 'L' : 'M'}${(i + 0.5) * step},${height - n / most * (height - 2)}`).join(' ') }
}

/** The rhythms of a complete pattern, one or two: the number of each pulse in the whole, and its wait to the next of the same rhythm. */
export function rhythms({ gaps_ms: gaps, parts }) {
  const turns = parts.length === 2 ? 2 : 1
  return (turns === 2 ? parts : [{ start: 0 }]).map(({ start }) => {
    const pulses = Array.from({ length: gaps.length / turns }, (_, i) => (start + turns * i) % gaps.length)
    return { pulses, gaps: pulses.map(i => gaps[i] + (turns === 2 ? gaps[(i + 1) % gaps.length] : 0)) }
  })
}

export const describePulse = (gaps, i) => `Pulse ${i + 1} of ${gaps.length}: ${ms(gaps[i])} ms to the next`

/** How long each wait is between the shortest (0) and the longest (1). */
export function shares(gaps) {
  const low = Math.min(...gaps), range = Math.max(...gaps) - low
  return gaps.map(gap => (range > 0.1 ? (gap - low) / range : 0.5))
}

const LARGER = [10, 5, 2] // how many times differences may be magnified
const KEEPS = 0.25 // of each wait at least, so that no pulse passes the next

/** The first spanMs as a drawing: { larger, rows }, a row of arcs for each rhythm: { i, from, to, share, beat }.
    i counts within the rhythm. Waits often differ by too little to see, so pulses are drawn larger times as far from
    their regular beat as they are; waits that take turns keep their real lengths. */
export function timeline(pattern, spanMs) {
  const { gaps_ms: gaps, kind, turns_ms: turnsMs, parts } = pattern
  const count = gaps.length, cycle = gaps.reduce((sum, gap) => sum + gap, 0), wait = cycle / count
  const waits = turnsMs.length || 1, turns = waits % parts.length ? waits * parts.length : waits
  let sum = 0
  const off = gaps.map((gap, i) => { const at = sum - i * wait; sum += gap; return at })
  const middle = Array.from({ length: turns }, (_, k) => mean(off.filter((_, i) => i % turns === k)))
  const beat = off.map((_, i) => i * wait + middle[i % turns])
  const drawnAt = larger => off.map((at, i) => beat[i] + larger * (at - middle[i % turns]))
  const inOrder = larger => {
    const at = drawnAt(larger)
    return gaps.every((gap, i) => (i + 1 < count ? at[i + 1] : at[0] + cycle) - at[i] >= KEEPS * gap)
  }
  const varies = (kind === 'irregular' || kind === 'turns') && off.some((at, i) => Math.abs(at - middle[i % turns]) > 1e-3)
  const larger = (varies && LARGER.find(inOrder)) || 1
  const at = drawnAt(larger), origin = larger > 1 ? Math.min(at[0], beat[0]) : 0
  const rows = rhythms(pattern).map(({ pulses, gaps: own }) => {
    const share = shares(own), arcs = []
    const place = (list, k) => list[pulses[k % pulses.length]] - origin
      + cycle * (Math.floor(k / pulses.length) - 1 + (pulses[k % pulses.length] < pulses[0])) // from the round before
    for (let k = 0; place(at, k + 1) <= spanMs; k++) {
      const from = place(at, k), i = k % pulses.length
      if (from > -1e-6) arcs.push({ i, from: Math.max(0, from), to: place(at, k + 1), share: share[i], beat: place(beat, k) })
    }
    return arcs
  })
  return { larger, rows }
}

/** Where the squares go, one a pulse, in a width: read like text. */
export function gridLayout(count, width) {
  const columns = count <= 64 ? 16 : 32
  const cellWidth = width / columns
  const cellHeight = Math.min(cellWidth, count > 256 ? 7 : 16)
  return { columns, cellWidth, cellHeight, height: Math.ceil(count / columns) * cellHeight }
}

/** The pulse at a point of the grid, or null. */
export function pulseAt({ columns, cellWidth, cellHeight }, count, x, y) {
  const column = Math.floor(x / cellWidth), i = Math.floor(y / cellHeight) * columns + column
  return column >= 0 && column < columns && y >= 0 && i < count ? i : null
}

/** The pulse a key moves to from i, or null for a key with no meaning here. */
export function pulseAfterKey(key, i, count, columns) {
  const step = { ArrowRight: 1, ArrowLeft: -1, ArrowDown: columns, ArrowUp: -columns }[key]
  if (key === 'Home') return 0
  if (key === 'End') return count - 1
  if (!step) return null
  if (i == null) return 0
  return i + step >= 0 && i + step < count ? i + step : i
}

// Dark for a short wait, light for a long one: blue, and orange for the second of two rhythms.
const RAMPS = [[[30, 58, 98], [190, 222, 255]], [[88, 44, 18], [255, 214, 176]]]
export const colour = (share, rhythm = 0) => {
  const [dark, light] = RAMPS[rhythm]
  return `rgb(${dark.map((from, c) => Math.round(from + (light[c] - from) * share)).join(',')})`
}
export const scale = rhythm => `linear-gradient(to right,${colour(0, rhythm)},${colour(1, rhythm)})`

// How a pulse sounds: pitch, time to rise and to fade, length and loudness. Two rhythms need tones far apart to be told apart.
const TAP = { hz: 1700, rise: 0, fade: 0.00032, length: 0.0025, loud: 1 }
const HIGH = { hz: 3000, rise: 0.0003, fade: 0.0021, length: 0.009, loud: 0.55 }
const LOW = { hz: 500, rise: 0.0008, fade: 0.0045, length: 0.019, loud: 1 }
const EDGE_S = 0.03, LOUDNESS = 0.35
const SLOW_TAPS_PER_S = 8, SLOW_LONGER = 3.3 // each tap rings longer when there is time for it

/** How many times slower the pulses must come to be heard one by one. */
export const slowness = pattern => Math.max(2, Math.round(pulseRate(pattern) / SLOW_TAPS_PER_S))

const tap = ({ hz, rise, fade, length, loud }, sampleRate) => Float32Array.from({ length: Math.round(length * sampleRate) }, (_, i) => {
  const t = i / sampleRate
  return loud * Math.min(1, rise ? t / rise : 1, (length - t) / 0.001) * Math.exp(-t / fade) * Math.sin(2 * Math.PI * hz * t)
})

/** The pulses as sound samples, at real speed or so many times slower. Only their timing is real; the tones are made up.
    low: the pulses of the second of two rhythms, or undefined if there is one. */
export function pulseSound(gaps, sampleRate, seconds, { low, slower = 1 } = {}) {
  const samples = new Float32Array(Math.round(seconds * sampleRate))
  const longer = slower > 1 ? SLOW_LONGER : 1
  const [first, second] = (low ? [HIGH, LOW] : [TAP]).map(sound => tap({ ...sound, fade: sound.fade * longer, length: sound.length * longer }, sampleRate))
  const isLow = new Set(low)
  for (let t = 0, k = 0; t < seconds * 1000; t += slower * gaps[k++ % gaps.length]) {
    const start = Math.round(t * sampleRate / 1000), sound = isLow.has(k % gaps.length) ? second : first
    for (let i = 0; i < sound.length && start + i < samples.length; i++) samples[start + i] += sound[i]
  }
  const loudest = samples.reduce((most, value) => Math.max(most, Math.abs(value)), 0)
  const edge = EDGE_S * sampleRate // faded in and out, so that it does not click
  return samples.map((value, i) => value / loudest * LOUDNESS * Math.min(1, i / edge, (samples.length - 1 - i) / edge))
}

const NTH = ['', '', 'second', 'third', 'fourth', 'fifth', 'sixth', 'seventh', 'eighth', 'ninth', 'tenth']
export const nth = n => NTH[n] ?? `${n}th`

/** The radars of a list [{ id, every }] in groups with one step, the same rhythm first: [{ every, radars: [{ id, name }] }].
    A radar not on the page is left out. */
export function families(shared, radars, label) {
  const known = new Map((radars ?? []).map(radar => [radar.id, radar]))
  const groups = new Map()
  for (const { id, every } of shared) {
    if (known.has(id)) groups.set(every, [...(groups.get(every) ?? []), known.get(id)])
  }
  return [...groups].sort(([a], [b]) => (a !== 1) - (b !== 1) || a - b).map(([every, list]) => ({
    every,
    radars: list.sort((a, b) => !a.pin?.note - !b.pin?.note)
      .map(radar => ({ id: radar.id, name: radar.pin?.note || `Radar ${label(radar)}` })),
  }))
}
