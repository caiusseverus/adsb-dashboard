// A radar's repeating pulse pattern, as /api/radar/tracks/{id}/pulses gives it: words, shapes and sound.

const ms = value => value.toFixed(2)
const mean = values => values.reduce((sum, value) => sum + value, 0) / values.length

/** Pulses a second, or null while the pattern does not tell. */
export function pulseRate(pattern) {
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
  if (parts.length === 2) return `Two rhythms, taking turns. ${repeat}`
  if (kind === 'turns') return `${waitsInTurn(turns)}. ${repeat}`
  if (kind === 'irregular') return `Irregular, ${ms(Math.min(...gaps))} to ${ms(Math.max(...gaps))} ms apart. ${repeat}`
  const [short, long] = twoWaits(gaps)
  return `Two waits, about ${ms(short)} and ${ms(long)} ms, in a fixed order. ${repeat}`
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

/** The waits of one rhythm that fit in the first spanMs, going round again if it is shorter: { i, from, to, share }.
    i counts within the rhythm; delay is when its first pulse is sent. */
export function hops(gaps, spanMs, delay = 0) {
  const share = shares(gaps), length = gaps.reduce((sum, gap) => sum + gap, 0), found = []
  // From the round before, for the pulses sent before the first one.
  for (let from = delay - length, k = 0; from + gaps[k % gaps.length] <= spanMs; k++) {
    const i = k % gaps.length, to = from + gaps[i]
    if (from > -1e-6) found.push({ i, from: Math.max(0, from), to, share: share[i] })
    from = to
  }
  return found
}

/** When a pulse of the whole pattern is sent, after the first. */
export const sentAt = (gaps, pulse) => gaps.slice(0, pulse).reduce((sum, gap) => sum + gap, 0)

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

const TAPS_HZ = [1700, 850], TAP_FADE_S = [0.00032, 0.0006], TAP_S = 0.004, EDGE_S = 0.03, LOUDNESS = 0.3

/** The pulses at real speed as sound samples. Only their timing is real: each is a short made-up tap, a lower one for
    the second of two rhythms. Those pulses are given in low. */
export function pulseSound(gaps, sampleRate, seconds, low = []) {
  const samples = new Float32Array(Math.round(seconds * sampleRate))
  const taps = TAPS_HZ.map((hz, kind) => Float32Array.from({ length: Math.round(TAP_S * sampleRate) }, (_, i) => {
    const t = i / sampleRate
    return Math.exp(-t / TAP_FADE_S[kind]) * Math.sin(2 * Math.PI * hz * t)
  }))
  const isLow = new Set(low)
  for (let t = 0, k = 0; t < seconds * 1000; t += gaps[k++ % gaps.length]) {
    const start = Math.round(t * sampleRate / 1000), tap = taps[isLow.has(k % gaps.length) ? 1 : 0]
    for (let i = 0; i < tap.length && start + i < samples.length; i++) samples[start + i] += tap[i]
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
