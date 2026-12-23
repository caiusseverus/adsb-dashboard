// The colours of index.css that drawings on a canvas need as plain values, and motion.
export const TEXT_MUTED = '#9da7b3'
export const TEXT_SOFT = '#c9d1d9'
export const NEUTRAL = '#8b949e'  // a series or mark that is "other" or unknown; readable as text too

/** Scrolls an element into view, gliding only for those who have not asked for less motion. */
export function glideTo(element) {
  const still = matchMedia('(prefers-reduced-motion: reduce)').matches
  element?.scrollIntoView({ behavior: still ? 'auto' : 'smooth', block: 'start' })
}
