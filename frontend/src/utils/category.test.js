import test from 'node:test'
import assert from 'node:assert/strict'
import { categoryOf, emergencyLabel, flaggedCategory, isMlatPosition } from './category.js'

test('emergency state covers squawks and explicit reports', () => {
  assert.equal(emergencyLabel({ emergency: 'none' }), null)
  assert.equal(emergencyLabel({ emergency: 'general' }), 'General emergency')
  assert.equal(emergencyLabel({ emergency: 'minfuel' }), 'Low fuel')
  assert.equal(emergencyLabel({ emergency: 'other' }), 'other')
  assert.ok(emergencyLabel({ squawk: '7700' }))
})

test('the source of the position decides MLAT, not that MLAT was ever heard', () => {
  assert.equal(isMlatPosition({ pos_source: 'mlat', mlat: false }), true)
  assert.equal(isMlatPosition({ pos_source: 'global_cpr', mlat: true }), false)
  assert.equal(isMlatPosition({ mlat: true }), true)
})

test('the most urgent category wins', () => {
  assert.equal(categoryOf({ emergency: 'minfuel', military: true }), 'emergency')
  assert.equal(categoryOf({ acas_ra_active: true, military: true }), 'acas')
  assert.equal(categoryOf({ pos_source: 'mlat', interesting: true }), 'mlat')
  assert.equal(categoryOf({ emergency: 'none' }), 'civil')
  assert.equal(flaggedCategory({ military: 1, mlat: 1 }), 'military')
  assert.equal(flaggedCategory({}), 'civil')
})
