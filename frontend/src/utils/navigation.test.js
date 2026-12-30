import test from 'node:test'
import assert from 'node:assert/strict'
import { isDebugPage, pageFor, visibleGroups } from './navigation.js'

const ids = (page, options) => visibleGroups(page, options).flatMap(group => group.views.map(([id]) => id))

test('every page is in one tab, and the optional ones only when they are on', () => {
  const usual = ids('live', { debug: false, localise: false })
  assert.equal(usual.length, 17)
  for (const id of ['commb', 'capabilities']) {
    assert.equal(pageFor(id, false), id)
    assert.equal(visibleGroups(id, { debug: false }).find(group => group.active).label, 'Receiver')
  }
  assert.equal(pageFor('messagefield', false), 'messagefield')
  assert.equal(visibleGroups('messagefield', { debug: false }).find(group => group.active).label, 'Receiver')
  assert.ok(!usual.some(isDebugPage) && !usual.includes('localise'))
  const all = ids('live', { debug: true, localise: true })
  assert.equal(new Set(all).size, 21)
  assert.equal(visibleGroups('sky', { debug: false }).find(group => group.active).label, 'Map')
})

test('a link to Located aircraft works while it is off, so that the page can say so', () => {
  assert.equal(pageFor('localise', false), 'localise')
  assert.ok(ids('localise', { debug: false, localise: false }).includes('localise'))
})

test('debug pages open only with debug on, and an unknown page opens Live', () => {
  assert.equal(pageFor('timing', true), 'timing')
  assert.equal(pageFor('timing', null), 'timing')
  assert.equal(pageFor('timing', false), 'live')
  assert.equal(pageFor('nonsense', true), 'live')
})
