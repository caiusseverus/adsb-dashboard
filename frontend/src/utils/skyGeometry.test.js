import test from 'node:test'
import assert from 'node:assert/strict'
import { elevDeg } from './skyGeometry.js'

test('Sky elevation uses receiver height and curvature', () => {
  assert.ok(Math.abs(elevDeg(1000, 1, 500) - 4.695) < .001)
  // Equal-height endpoints see each other half the central angle below horizontal.
  assert.ok(Math.abs(elevDeg(500, 100, 500) + 50 / 3440.065 * 180 / Math.PI) < 1e-9)
  assert.ok(elevDeg(35000, 200) < 0)
})

test('Sky handles rounded overhead ranges and rejects missing coordinates', () => {
  assert.equal(elevDeg(1000, 0, 500), 90)
  assert.equal(elevDeg(500, 0, 500), null)
  assert.equal(elevDeg(null, 2), null)
  assert.equal(elevDeg(5000, -1), null)
  assert.equal(elevDeg(5000, NaN), null)
})
