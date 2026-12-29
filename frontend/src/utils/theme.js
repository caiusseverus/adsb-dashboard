// The colours of index.css that drawings on a canvas need as plain values, and motion.
export const TEXT_MUTED = '#9da7b3'
export const TEXT_SOFT = '#c9d1d9'
export const GOOD = '#3fb950'
export const WARN = '#d29922'
// What a thing is, the same on every page. ADS-B shares its green with "good".
export const ADSB = GOOD
export const MLAT = '#58a6ff'
export const MILITARY = '#bc8cff'
export const ACAS = '#f0883e'
export const EMERGENCY = '#f85149'
export const NEUTRAL = '#8b949e'  // a series or mark that is "other" or unknown; readable as text too

/** A colour of index.css as it is now, for a canvas; `otherwise` where this look does not set it. */
export const cssColour = (name, otherwise) => getComputedStyle(document.documentElement).getPropertyValue(name).trim() || otherwise

/** Scrolls an element into view, gliding only for those who have not asked for less motion. */
export function glideTo(element) {
  const still = matchMedia('(prefers-reduced-motion: reduce)').matches
  element?.scrollIntoView({ behavior: still ? 'auto' : 'smooth', block: 'start' })
}
