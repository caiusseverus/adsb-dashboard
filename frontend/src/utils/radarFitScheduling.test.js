import test from 'node:test'
import assert from 'node:assert/strict'
import { describePace } from './codesTable.js'
import { confirmSavedFitScheduling, describeFitScheduling } from './radarFitScheduling.js'

test('requested policy and worker observation are independent, with legacy and stale unknown', () => {
  const pref = { configurable: true, enabled: true }
  assert.match(describeFitScheduling(pref, null), /Saved: on.*unconfirmed/)
  assert.match(describeFitScheduling(pref, { free_cpu: .93, idle_factor: 1.12 }), /unconfirmed/)
  assert.match(describeFitScheduling(pref, { fit_as_soon_as_eligible: false }), /last reported off/)
  assert.match(describeFitScheduling(pref, { fit_as_soon_as_eligible: true }), /last reported fit as soon as eligible/)
  assert.match(describeFitScheduling({ ...pref, configurable: false }, null), /worker disabled/)
})


test('bypassed pacing is not labelled 100% working with no CPU sample', () => {
  assert.equal(describePace({ fit_as_soon_as_eligible: true, free_cpu: null, idle_factor: 0 }),
    'Search last reported: fit pacing bypassed; CPU headroom not sampled')
  assert.match(describePace({ free_cpu: .93, idle_factor: 1 / .47 - 1 }), /93 % CPU free, working 47 %/)
})


test('successful HTTP read without a valid matching preference cannot confirm a save', async () => {
  let looked = 0
  const saved = { fitScheduling: { configurable: true, enabled: true } }
  assert.equal(await confirmSavedFitScheduling(true, async () => false, () => saved), false)
  assert.equal(await confirmSavedFitScheduling(true, async () => true, () => ({ fitScheduling: null })), false)
  assert.equal(await confirmSavedFitScheduling(false, async () => true, () => saved), false)
  let finish
  const pending = confirmSavedFitScheduling(true, () => new Promise(resolve => { finish = resolve }), () => {
    looked += 1
    return saved
  })
  assert.equal(looked, 0)
  finish(true)
  assert.equal(await pending, true)
  assert.equal(looked, 1)
})
