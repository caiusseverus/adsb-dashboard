import assert from 'node:assert/strict'
import test from 'node:test'
import { setupNotice } from './setupNotice.js'

test('Nothing is called missing before the server has answered', () => {
  for (const page of ['live', 'flow', 'fleet']) assert.equal(setupNotice(page, null), null)
})

test('Without a location, pages that need it are replaced and others say what is empty', () => {
  const settings = { receiver: null, homeCountry: 'France' }
  for (const page of ['sky', 'flow', 'coverage', 'replay']) assert.equal(setupNotice(page, settings).replacesPage, true)
  for (const page of ['live', 'map', 'receiver', 'timing', 'messagefield', 'radar', 'localise']) {
    assert.equal(setupNotice(page, settings).title, 'Receiver location not set')
    assert.equal(setupNotice(page, settings).inSettings, true)
    assert.equal(setupNotice(page, settings).replacesPage, false)
  }
  for (const page of ['history', 'fleet', 'settings']) assert.equal(setupNotice(page, settings), null)
})

test('A location on the equator or meridian counts as set', () => {
  assert.equal(setupNotice('live', { receiver: [0, 0], homeCountry: '' }), null)
})

test('A missing home country is said where military origin is shown', () => {
  const settings = { receiver: [51, 0], homeCountry: null }
  assert.deepEqual(setupNotice('fleet', settings).name, 'HOME_COUNTRY')
  assert.equal(setupNotice('sightings', settings).replacesPage, false)
  assert.equal(setupNotice('map', settings), null)
})
