import assert from 'node:assert/strict'
import test from 'node:test'
import { drawChanged } from './mapLayers.js'

test('only items whose drawing changed are drawn again, and those gone are removed', () => {
  const on = new Set()
  const layer = { addLayer: group => on.add(group), removeLayer: group => on.delete(group) }
  const drawn = new Map()
  let made = 0
  const draws = []
  const draw = items => drawChanged(layer, drawn, items.map(([key, sign]) => ({ key, sign, draw: () => draws.push(key) })), () => ({ n: made++ }))
  draw([['a', [1]], ['b', [1]]])
  draw([['a', [1]], ['b', [2]]])
  assert.deepEqual(draws, ['a', 'b', 'b'])
  assert.equal(on.size, 2, 'the old drawing of b is gone')
  draw([['b', [2]]])
  assert.deepEqual([draws.length, on.size, [...drawn.keys()]], [3, 1, ['b']])
})
