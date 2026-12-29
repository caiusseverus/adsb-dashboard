import assert from 'node:assert/strict'
import { readdirSync, readFileSync } from 'node:fs'
import test from 'node:test'
import { GOOD, MLAT, TEXT_MUTED, TEXT_SOFT, WARN } from './theme.js'

const src = new URL('..', import.meta.url)
const css = readFileSync(new URL('index.css', src), 'utf8')
const atlas = css.match(/:root\[data-look='atlas'\] \{([^}]*)\}/)[1]
const token = (name, look = css) => (look.match(new RegExp(`--${name}: *(#[0-9a-f]{6})`)) ?? css.match(new RegExp(`--${name}: *(#[0-9a-f]{6})`)))[1]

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
  assert.equal(TEXT_MUTED, token('text-muted'))
  assert.equal(TEXT_SOFT, token('text-soft'))
  assert.equal(GOOD, token('good'))
  assert.equal(WARN, token('warn'))
  assert.equal(MLAT, token('accent'))
})

test('Every text colour can be read on every surface', () => {
  for (const text of ['text', 'text-soft', 'text-muted', 'accent', 'good', 'warn'])
    for (const surface of ['bg', 'surface', 'border'])
      assert.ok(contrast(token(text), token(surface)) >= 4.5, `${text} on ${surface}`)
})

test('The Atlas look can be read as well, alerts and the chosen aircraft or radar included', () => {
  for (const text of ['text', 'text-soft', 'text-muted', 'accent', 'good', 'warn', 'select', 'emergency-text'])
    for (const surface of ['bg', 'surface', 'border', 'inset', 'hover'])
      assert.ok(contrast(token(text, atlas), token(surface, atlas)) >= 4.5, `${text} on ${surface}`)
  assert.ok(contrast(token('bg', atlas), token('select', atlas)) >= 4.5, 'the label of the open radar')
})

test('No page brings back the greys too dark for text, or hides the focus ring', () => {
  for (const file of readdirSync(src, { recursive: true }).filter(name => /\.(css|jsx)$/.test(name))) {
    const code = readFileSync(new URL(file, src), 'utf8')
    assert.doesNotMatch(code, /(?<![-\w])(color|fill): *'?#(484f58|30363d|6e7681)/i, file)
    assert.doesNotMatch(code, /outline: *none/, file)
  }
})
