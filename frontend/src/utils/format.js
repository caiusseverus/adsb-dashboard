// How every page writes times, ages, heights, distances and sizes. All times are UTC and say so.
// The server stores its days in UTC, so local times would put some of them on the wrong day.

const DATE_TIME = new Intl.DateTimeFormat('en-GB', {
  day: 'numeric', month: 'short', year: 'numeric', hour: '2-digit', minute: '2-digit', timeZone: 'UTC',
})

/** A Unix time as "23 Dec 2026, 14:05 UTC", or '—' if absent. */
export function fmtDateTime(unix) {
  return unix ? DATE_TIME.format(unix * 1000) + ' UTC' : '—'
}

/** Only the date, "23 Dec 2026". */
export const fmtDate = unix => fmtDateTime(unix).split(',')[0]

/** Only the time of day, "14:05 UTC". */
export function fmtClock(unix) {
  return unix ? new Date(unix * 1000).toISOString().slice(11, 16) + ' UTC' : '—'
}

/** From one time to another: "23 Dec 2026, 14:05–14:52 UTC", with both dates when they differ. */
export function fmtSpan(start, end) {
  if (!start || !end) return fmtDateTime(start || end)
  const from = DATE_TIME.format(start * 1000)
  const sameDay = Math.floor(start / 86400) === Math.floor(end / 86400)
  return `${from}${sameDay ? '–' : ' – '}${sameDay ? fmtClock(end) : fmtDateTime(end)}`
}

/** A length of time in its largest whole unit: "45 s", "5 min", "30 h", "12 days". */
export function fmtPeriod(seconds) {
  if (seconds == null) return '—'
  if (seconds < 60) return `${Math.max(0, Math.floor(seconds))} s`
  if (seconds < 3600) return `${Math.floor(seconds / 60)} min`
  if (seconds < 2 * 86400) return `${Math.floor(seconds / 3600)} h`
  return `${Math.floor(seconds / 86400).toLocaleString()} days`
}

/** How long ago a Unix time was: "5 min ago". */
export function formatAgo(unix, now = Date.now() / 1000) {
  if (!unix) return '—'
  return now - unix < 60 ? 'just now' : fmtPeriod(now - unix) + ' ago'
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

export const KM_PER_NM = 1.852

/** A distance held in km, in nautical miles like every other one here. Below 1 km it is in metres. */
export function formatKm(km, digits = 1) {
  if (km == null) return '—'
  return km < 1 ? `${Math.round(km * 1000)} m` : `${(km / KM_PER_NM).toFixed(digits)} nm`
}
export const kmToNm = km => km / KM_PER_NM
