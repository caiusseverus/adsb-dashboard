// Pair IDs follow the native candidate loop. The winning formats use a different order.
export const candidates = [
  ['Empty', 'No payload'],
  ['1,0', 'Datalink capabilities'],
  ['2,0', 'Aircraft identification'],
  ['3,0', 'ACAS resolution advisory'],
  ['1,7', 'Register capabilities'],
  ['4,0', 'Vertical intention'],
  ['5,0', 'Track and turn'],
  ['6,0', 'Heading and speed'],
  ['4,4', 'Routine weather candidate'],
]
export const winningFormats = [1, 4, 2, 3, 5, 6, 7, 8].map(id => candidates[id])

export function replyCounts(bin) {
  const ties = bin.outcomes[3]
  const multiple = ties + bin.outcomes[4]
  const total = bin.outcomes.reduce((sum, n) => sum + n, bin.missing)
  return { total, multiple, ties }
}

export function share(n, total) {
  if (!total) return '—'
  if (n && n / total < 0.0001) return '<0.01%'
  return (100 * n / total).toFixed(2) + '%'
}

export function combineBins(bins) {
  const counts = { outcomes: Array(6).fill(0), wins: Array(8).fill(0), skips: Array(3).fill(0), missing: 0, elapsed: 0 }
  const pairs = new Map()
  for (const bin of bins) {
    counts.elapsed += bin.elapsed
    counts.missing += bin.missing
    for (const field of ['outcomes', 'wins', 'skips']) {
      bin[field].forEach((n, i) => { counts[field][i] += n })
    }
    for (const [a, b, positive, tied] of bin.pairs) {
      const id = a + '-' + b
      const pair = pairs.get(id) ?? { id, a, b, positive: 0, tied: 0 }
      pair.positive += positive
      pair.tied += tied
      pairs.set(id, pair)
    }
  }
  return {
    ...counts, ...replyCounts(counts),
    pairs: [...pairs.values()].sort((a, b) => b.positive - a.positive || a.a - b.a || a.b - b.b),
  }
}
