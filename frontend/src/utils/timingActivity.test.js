import test from 'node:test'
import assert from 'node:assert/strict'
import { activityPath } from './timingActivity.js'

test('activity uses fixed 250 ms bins and scales to each code’s peak', () => {
  assert.equal(activityPath([100, 1000000, 1000100, 2000000], 2000000, 1), 'M0 21v-20M4 21v-10')
  assert.equal(activityPath([], 2000000, 1), '')
})
