// Checks for what is typed into Settings. Each returns { value } or { error }.
// Fields are plain text, because a number field hides what it cannot read and calls it blank.

/** A limit that may be left blank for none. */
export function readLimit(text, name = 'range') {
  const trimmed = text.trim()
  if (!trimmed) return { value: null }
  return /^\d+(\.\d+)?$/.test(trimmed) && Number(trimmed) > 0
    ? { value: Number(trimmed) } : { error: `Enter a ${name} above 0, or leave it blank for any` }
}

export function readWhole(text, min, max = Infinity) {
  const value = /^\d+$/.test(String(text).trim()) ? Number(text) : NaN
  if (value >= min && value <= max) return { value }
  return { error: max === Infinity ? `Enter a whole number, ${min} or more` : `Enter a whole number from ${min} to ${max}` }
}

export function readIcao(text) {
  const value = text.trim().toUpperCase()
  return /^[0-9A-F]{6}$/.test(value) ? { value } : { error: 'Enter 6 characters, 0–9 and A–F' }
}
