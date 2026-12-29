// The colours of index.css that drawings on a canvas need as plain values, the choice of look, and motion.
export const LOOKS = {
  atlas: {
    BG: '#0e1b27', SURFACE: '#13242f', INSET: '#10202b',
    RAISED: '#1b303e',  // --border
    LINE: '#2a414e',
    LINE_STRONG: '#46616f',  // --border-control
    TEXT: '#eee9d9', TEXT_SOFT: '#d7e4e7', TEXT_MUTED: '#aec0c8',
    SELECT: '#7fe3e8',
    SELECT_ROW: '#1c3640',  // its tint, on a canvas
    DRAFT: '#eee9d9', RADAR_OPEN: '#7fe3e8',
    TERRAIN_FILLS: ['#1d221f', '#232620', '#2a2a21', '#332f22'],
    TERRAIN_EDGES: ['#454034', '#4d4737', '#554d3a', '#5e543d'],
  },
  classic: {
    BG: '#0b0c10', SURFACE: '#161b22', INSET: '#0d1117', RAISED: '#21262d', LINE: '#21262d', LINE_STRONG: '#30363d',
    TEXT: '#e6edf3', TEXT_SOFT: '#c9d1d9', TEXT_MUTED: '#9da7b3',
    SELECT: '#79c0ff', SELECT_ROW: '#13233a', DRAFT: '#39d0d8', RADAR_OPEN: '#f0883e',
    TERRAIN_FILLS: ['#19150f', '#1e190f', '#251f13', '#2e2416'],
    TERRAIN_EDGES: ['#3a2f1e', '#3e3220', '#433524', '#4a3728'],
  },
}

// index.html reads the choice before anything is drawn. Drawings take their colours once, as they load.
export const LOOK = globalThis.document?.documentElement.dataset.look === 'classic' ? 'classic' : 'atlas'
export const {
  BG, SURFACE, INSET, RAISED, LINE, LINE_STRONG, TEXT, TEXT_SOFT, TEXT_MUTED,
  SELECT, SELECT_ROW, DRAFT, RADAR_OPEN, TERRAIN_FILLS, TERRAIN_EDGES,
} = LOOKS[LOOK]

/** Keeps the choice in this browser and loads the page again in it. Throws if the browser keeps nothing. */
export function changeLook(look) {
  localStorage.setItem('look', look)
  location.reload()
}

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
