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

export function describePattern({ kind, gaps_ms: gaps, cycle_ms: cycle }) {
  if (kind === 'steady') return `Steady, every ${ms(cycle / gaps.length)} ms`
  const repeat = `${gaps.length} pulses, repeating every ${ms(cycle / 1000)} s`
  if (kind === 'irregular') return `Irregular, ${ms(Math.min(...gaps))} to ${ms(Math.max(...gaps))} ms apart. ${repeat}`
  const [short, long] = twoWaits(gaps)
  return kind === 'alternating'
    ? `Alternating, about ${ms(short)} ms, then ${ms(long)} ms. ${repeat}`
    : `Two waits, about ${ms(short)} and ${ms(long)} ms, in a fixed order. ${repeat}`
}

export const describePulse = (gaps, i) => `Pulse ${i + 1} of ${gaps.length}: ${ms(gaps[i])} ms to the next`

/** How long each wait is between the shortest (0) and the longest (1). */
export function shares(gaps) {
  const low = Math.min(...gaps), range = Math.max(...gaps) - low
  return gaps.map(gap => (range > 0.1 ? (gap - low) / range : 0.5))
}

/** The waits that fit in the first spanMs, going round the pattern again if it is shorter: { i, from, to, share }. */
export function hops(gaps, spanMs) {
  const share = shares(gaps), found = []
  for (let from = 0, k = 0; ; k++) {
    const i = k % gaps.length, to = from + gaps[i]
    if (to > spanMs) return found
    found.push({ i, from, to, share: share[i] })
    from = to
  }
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

const DARK = [30, 58, 98], LIGHT = [190, 222, 255]
export const colour = share => `rgb(${DARK.map((from, c) => Math.round(from + (LIGHT[c] - from) * share)).join(',')})`
export const SCALE = `linear-gradient(to right,${colour(0)},${colour(1)})`

const TAP_HZ = 1700, TAP_FADE_S = 0.00032, TAP_S = 0.0025, EDGE_S = 0.03, LOUDNESS = 0.3

/** The pulses at real speed as sound samples. Only their timing is real: each is the same short made-up tap. */
export function pulseSound(gaps, sampleRate, seconds) {
  const samples = new Float32Array(Math.round(seconds * sampleRate))
  const tap = Float32Array.from({ length: Math.round(TAP_S * sampleRate) }, (_, i) => {
    const t = i / sampleRate
    return Math.exp(-t / TAP_FADE_S) * Math.sin(2 * Math.PI * TAP_HZ * t)
  })
  for (let t = 0, k = 0; t < seconds * 1000; t += gaps[k++ % gaps.length]) {
    const start = Math.round(t * sampleRate / 1000)
    for (let i = 0; i < tap.length && start + i < samples.length; i++) samples[start + i] += tap[i]
  }
  const loudest = samples.reduce((most, value) => Math.max(most, Math.abs(value)), 0)
  const edge = EDGE_S * sampleRate // faded in and out, so that it does not click
  return samples.map((value, i) => value / loudest * LOUDNESS * Math.min(1, i / edge, (samples.length - 1 - i) / edge))
}

/** Which radars share this one's sequence, as [{ id, name }] lists. A radar not on the page is left out. */
export function families({ same, mixes, mixed_into: mixedInto }, radars, label) {
  const known = new Map((radars ?? []).map(radar => [radar.id, radar]))
  const named = ids => ids.map(id => known.get(id)).filter(Boolean)
    .sort((a, b) => !a.pin?.note - !b.pin?.note)
    .map(radar => ({ id: radar.id, name: radar.pin?.note || `Radar ${label(radar)}` }))
  return { same: named(same), mixes: mixes.map(named).filter(list => list.length), mixedInto: named(mixedInto) }
}
