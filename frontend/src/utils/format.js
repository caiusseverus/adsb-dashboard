// Shared display-formatting utilities used across multiple components.

/** Format a Unix timestamp as a locale date+time string, or '—' if absent. */
export function fmtTs(unix) {
  if (!unix) return '—'
  return new Date(unix * 1000).toLocaleString()
}

/** Format a byte count as B / KB / MB / GB, or '—' if absent. */
export function fmtBytes(n) {
  if (n == null) return '—'
  if (n < 1024) return `${n} B`
  if (n < 1024 ** 2) return `${(n / 1024).toFixed(1)} KB`
  if (n < 1024 ** 3) return `${(n / 1024 ** 2).toFixed(1)} MB`
  return `${(n / 1024 ** 3).toFixed(2)} GB`
}

/** Format an altitude in feet with thousands separator, or '—' if absent. */
export function fmtAlt(alt) {
  if (alt == null) return '—'
  return alt.toLocaleString() + ' ft'
}
