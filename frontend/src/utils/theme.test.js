import assert from 'node:assert/strict'
import { readdirSync, readFileSync } from 'node:fs'
import test from 'node:test'
import { GOOD, LOOK, LOOKS, MLAT, WARN } from './theme.js'

const src = new URL('..', import.meta.url)
const css = readFileSync(new URL('index.css', src), 'utf8')
const classic = css.match(/:root\[data-look='classic'\] \{([^}]*)\}/)[1]
const find = (name, text) => text.match(new RegExp(`--${name}: *(#[0-9a-f]{6}|var\\(--[a-z-]+\\))`))?.[1]
const token = (name, look) => {
  const value = (look === 'classic' && find(name, classic)) || find(name, css)
  return value.startsWith('var') ? token(value.slice(6, -1), look) : value
}

function luminance(hex) {
  const [r, g, b] = [1, 3, 5].map(i => parseInt(hex.slice(i, i + 2), 16) / 255)
    .map(v => v <= 0.03928 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4)
  return 0.2126 * r + 0.7152 * g + 0.0722 * b
}
const contrast = (a, b) => {
  const [hi, lo] = [luminance(a), luminance(b)].sort((x, y) => y - x)
  return (hi + 0.05) / (lo + 0.05)
}

for (const [look, colours] of Object.entries(LOOKS)) {
  test(`Canvas colours are those of the style sheet: ${look}`, () => {
    const same = { bg: 'BG', surface: 'SURFACE', inset: 'INSET', border: 'RAISED', line: 'LINE', 'border-control': 'LINE_STRONG', text: 'TEXT',
      'text-soft': 'TEXT_SOFT', 'text-muted': 'TEXT_MUTED', select: 'SELECT', draft: 'DRAFT', 'radar-open': 'RADAR_OPEN' }
    for (const [name, key] of Object.entries(same)) assert.equal(colours[key], token(name, look), name)
    for (const [name, value] of Object.entries({ good: GOOD, warn: WARN, accent: MLAT })) assert.equal(value, token(name, look), name)
    assert.deepEqual(Object.keys(colours), Object.keys(LOOKS.atlas))
  })

  test(`Every text colour can be read on every surface: ${look}`, () => {
    for (const text of ['text', 'text-soft', 'text-muted', 'accent', 'good', 'warn', 'select', 'emergency-text'])
      for (const surface of ['bg', 'surface', 'border', 'inset', 'hover'])
        assert.ok(contrast(token(text, look), token(surface, look)) >= 4.5, `${text} on ${surface}`)
    assert.ok(contrast(token('bg', look), token('radar-open', look)) >= 4.5, 'the label of the open radar')
  })
}

test('Atlas is the look unless Classic is chosen', () => assert.equal(LOOK, 'atlas'))

test('No page brings back the greys too dark for text, or hides the focus ring', () => {
  for (const file of readdirSync(src, { recursive: true }).filter(name => /\.(css|jsx)$/.test(name))) {
    const code = readFileSync(new URL(file, src), 'utf8')
    assert.doesNotMatch(code, /(?<![-\w])(color|fill): *'?#(484f58|30363d|6e7681)/i, file)
    assert.doesNotMatch(code, /outline: *none/, file)
  }
})

test('Pages leave the colours of a look to index.css and theme.js', () => {
  for (const file of readdirSync(src, { recursive: true }).filter(name => /\.(css|jsx?)$/.test(name) && !name.includes('.test.') && !['index.css', 'utils/theme.js'].includes(name))) {
    const code = readFileSync(new URL(file, src), 'utf8')
    assert.doesNotMatch(code, /(?:#|0x)(?:0b0c10|0d1117|161b22|1c2128|21262d|30363d|484f58|0e1b27|13242f|10202b|1b303e|2a414e|46616f)/i, file)
  }
})
