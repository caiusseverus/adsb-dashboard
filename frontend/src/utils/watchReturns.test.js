import test from 'node:test'
import assert from 'node:assert/strict'
import { watchReturns } from './watchReturns.js'

const entry = { icao: 'AB1234', max_range_nm: 50 }
const live = { icao: 'AB1234', range_nm: 50, registration: 'G-TEST' }

test('ignore current traffic and brief gaps, notify once for a returning session', () => {
  let state = watchReturns(new Map(), [entry], [live], 100)
  assert.deepEqual(state.arrivals, [])
  state = watchReturns(state.next, [entry], [], 200)
  state = watchReturns(state.next, [entry], [live], 3700)
  assert.deepEqual(state.arrivals, [])
  state = watchReturns(state.next, [entry], [live], 7301)
  assert.deepEqual(state.arrivals, [{ icao: entry.icao, label: 'G-TEST' }])
  assert.deepEqual(watchReturns(state.next, [entry], [live], 7310).arrivals, [])
})

test('only alert on entry within configured range and forget removed aircraft', () => {
  let state = watchReturns(new Map(), [entry], [], 100)
  for (const range_nm of [null, 51]) {
    state = watchReturns(state.next, [entry], [{ ...live, range_nm }], 110)
    assert.deepEqual(state.arrivals, [])
  }
  assert.equal(watchReturns(state.next, [entry], [live], 120).arrivals.length, 1)
  assert.equal(watchReturns(state.next, [], [live], 120).next.size, 0)
})
