import test from 'node:test'
import assert from 'node:assert/strict'
import { autopilotModes, emitterCategory, gpsAccuracy, rollAngle, selectedAltitude, turnRate } from './flightDetails.js'

test('nothing is shown for a value that is not known', () => {
  for (const words of [autopilotModes, emitterCategory, gpsAccuracy, rollAngle, selectedAltitude, turnRate]) {
    assert.equal(words(null), null)
    assert.equal(words(undefined), null)
  }
})

test('autopilot modes leave out TCAS, and none engaged gives no row', () => {
  assert.equal(autopilotModes(['vnav', 'tcas', 'autopilot', 'lnav']), 'Autopilot, LNAV, VNAV')
  assert.equal(autopilotModes(['tcas']), null)
  assert.equal(autopilotModes([]), null)
})

test('both sources of a selected altitude show the same figure', () => {
  assert.equal(selectedAltitude(38000), 38000)  // Comm-B, steps of 16 ft
  assert.equal(selectedAltitude(38016), 38000)  // ADS-B, steps of 32 ft
  assert.equal(selectedAltitude(3008), 3000)
})

test('roll and turn name the side, and small ones none', () => {
  assert.equal(rollAngle(-24.4), '24° left')
  assert.equal(rollAngle(24.4), '24° right')
  assert.equal(rollAngle(-0.35), 'Wings level')
  assert.equal(turnRate(-1.52), '1.5°/s left')
  assert.equal(turnRate(0.03), 'Straight')
})

test('accuracy and category', () => {
  assert.equal(gpsAccuracy(10), 'Within 10 m')
  assert.equal(gpsAccuracy(0), 'Unknown')
  assert.equal(gpsAccuracy(15), null)
  assert.equal(emitterCategory('A7'), 'Helicopter')
  assert.equal(emitterCategory('A0'), null)
})
