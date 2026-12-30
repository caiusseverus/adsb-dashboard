export const share = (count, total) => count != null && total > 0 ? count * 100 / total : null

export function percent(value) {
  if (!Number.isFinite(value)) return '—'
  if (value > 0 && value < 0.01) return '<0.01%'
  if (value < 100 && value > 99.99) return '>99.99%'
  return value.toLocaleString('en-GB', { maximumFractionDigits: 2 }) + '%'
}

export function qualityPoint(p) {
  const reports = p.alt25 == null || p.alt100 == null ? null : p.alt25 + p.alt100
  return { ...p, reports, gillham: share(p.alt100, reports),
    zero: share(p.signal_zero, p.signal_measured),
    maximum: share(p.signal_max, p.signal_measured),
    missing: share(p.signal_missing, p.signal_measured + p.signal_missing) }
}

export function signalPattern(bins) {
  const used = bins.flatMap((n, i) => n ? [i] : [])
  if (!used.length) return 'No measured bytes'
  if (used.length === 1) {
    if (used[0] === 0) return 'All zero'
    if (used[0] === 255) return 'All 255'
    return 'Constant byte ' + used[0]
  }
  if (used.length < 4) return ''
  const gcd = (a, b) => b ? gcd(b, a % b) : a
  const step = used.reduce((d, byte) => gcd(d, byte - used[0]), 0)
  return step > 1 ? 'Values spaced in steps of ' + step : ''
}
