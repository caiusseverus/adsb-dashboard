import assert from 'node:assert/strict'
import { readdirSync, readFileSync } from 'node:fs'
import test from 'node:test'
import { BG, GOOD, INSET, LINE, LINE_STRONG, MLAT, RAISED, SELECT, SURFACE, TEXT, TEXT_MUTED, TEXT_SOFT, WARN } from './theme.js'

const src = new URL('..', import.meta.url)
const css = readFileSync(new URL('index.css', src), 'utf8')
const token = name => css.match(new RegExp(`--${name}: *(#[0-9a-f]{6})`))[1]

function luminance(hex) {
  const [r, g, b] = [1, 3, 5].map(i => parseInt(hex.slice(i, i + 2), 16) / 255)
    .map(v => v <= 0.03928 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4)
  return 0.2126 * r + 0.7152 * g + 0.0722 * b
}
const contrast = (a, b) => {
  const [hi, lo] = [luminance(a), luminance(b)].sort((x, y) => y - x)
  return (hi + 0.05) / (lo + 0.05)
}

test('Canvas colours are those of the style sheet', () => {
  const same = { bg: BG, surface: SURFACE, inset: INSET, border: RAISED, line: LINE, 'border-control': LINE_STRONG, text: TEXT, draft: TEXT,
    'text-soft': TEXT_SOFT, 'text-muted': TEXT_MUTED, select: SELECT, good: GOOD, warn: WARN, accent: MLAT }
  for (const [name, value] of Object.entries(same)) assert.equal(value, token(name), name)
})

test('Every text colour can be read on every surface', () => {
  for (const text of ['text', 'text-soft', 'text-muted', 'accent', 'good', 'warn', 'select', 'emergency-text'])
    for (const surface of ['bg', 'surface', 'border', 'inset', 'hover'])
      assert.ok(contrast(token(text), token(surface)) >= 4.5, `${text} on ${surface}`)
  assert.ok(contrast(token('bg'), token('select')) >= 4.5, 'the label of the open radar')
})

test('No page brings back the greys too dark for text, or hides the focus ring', () => {
  for (const file of readdirSync(src, { recursive: true }).filter(name => /\.(css|jsx)$/.test(name))) {
    const code = readFileSync(new URL(file, src), 'utf8')
    assert.doesNotMatch(code, /(?<![-\w])(color|fill): *'?#(484f58|30363d|6e7681)/i, file)
    assert.doesNotMatch(code, /outline: *none/, file)
  }
})

test('No page brings back the black and grey the pages had before the Atlas look', () => {
  for (const file of readdirSync(src, { recursive: true }).filter(name => /\.(css|jsx?)$/.test(name) && !name.includes('.test.'))) {
    const code = readFileSync(new URL(file, src), 'utf8')
    assert.doesNotMatch(code, /(?:#|0x)(?:0b0c10|0d1117|161b22|1c2128|21262d|30363d|484f58)/i, file)
  }
})
