// Normalised height above the baseline. Equal vertical steps represent decades
// for gaps, or 12 dB for signal. Missing readings never become 0 dBFS.
export function scatterHeight(events, index, gaps) {
  const event = events[index]
  if (!gaps) {
    if (!Number.isFinite(event.signal_dbfs)) return null
    return Math.max(0, Math.min(1, 1 + event.signal_dbfs / 48))
  }
  if (!index) return null
  const delta = event.arrival_us - events[index - 1].arrival_us
  if (!Number.isFinite(delta) || delta < 0) return null
  return Math.min(1, Math.log10(Math.max(1, delta)) / 6)
}
