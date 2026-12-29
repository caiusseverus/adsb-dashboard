// The colours of index.css that drawings on a canvas need as plain values, and motion.
export const BG = '#0e1b27'
export const SURFACE = '#13242f'
export const INSET = '#10202b'
export const RAISED = '#1b303e'  // --border
export const LINE = '#2a414e'
export const LINE_STRONG = '#46616f'  // --border-control
export const TEXT = '#eee9d9'
export const TEXT_SOFT = '#d7e4e7'
export const TEXT_MUTED = '#aec0c8'
export const SELECT = '#7fe3e8'
export const SELECT_ROW = '#1c3640'  // its tint, on a canvas
export const GOOD = '#3fb950'
export const WARN = '#d29922'
// What a thing is, the same on every page. ADS-B shares its green with "good".
export const ADSB = GOOD
export const MLAT = '#58a6ff'
export const MILITARY = '#bc8cff'
export const ACAS = '#f0883e'
export const EMERGENCY = '#f85149'
export const NEUTRAL = '#8b949e'  // a series or mark that is "other" or unknown; readable as text too

// What the charts share.
export const TICK = { fill: TEXT_MUTED, fontSize: 11 }
export const TOOLTIP = { background: INSET, border: `1px solid ${LINE_STRONG}`, color: TEXT_SOFT, fontSize: 12 }

/** Scrolls an element into view, gliding only for those who have not asked for less motion. */
export function glideTo(element) {
  const still = matchMedia('(prefers-reduced-motion: reduce)').matches
  element?.scrollIntoView({ behavior: still ? 'auto' : 'smooth', block: 'start' })
}
