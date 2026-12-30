import assert from 'node:assert/strict'
import test from 'node:test'
import { formatAddress, icaoAddress, parseAddress, periodOf, textOf, valueOf, wholeNumber } from './address.js'

test('An address keeps its page and choices, whatever they hold', () => {
  for (const hash of ['#/map', '#/sightings?search=A+%26+B%3D1&days=7', '#/fleet?operator=%C3%85land']) {
    assert.equal(formatAddress(parseAddress(hash)), hash)
  }
  assert.equal(parseAddress('').page, 'live')
  assert.equal(parseAddress('#').page, 'live')
  assert.equal(parseAddress('#/map?q=%E0%A4%A').page, 'map')
})

test('A value the page does not offer gives the usual one', () => {
  assert.equal(valueOf('7', 30, [1, 7, 30]), 7)
  assert.equal(valueOf('8', 30, [1, 7, 30]), 30)
  assert.equal(valueOf('all', 1, [1, null]), null)
  assert.equal(valueOf(null, 1, [1, null]), 1)
  assert.equal(valueOf('1', false), true)
  assert.equal(valueOf('0', true), false)
  assert.equal(valueOf('yes', true), true)
  assert.equal(valueOf('-3', 0), 0)
  assert.equal(valueOf('x', null, wholeNumber), null)
  assert.equal(valueOf('5', null, wholeNumber), 5)
})

test('Every offered value reads back as itself', () => {
  for (const value of [null, true, false, 0, 24, 'paths']) {
    assert.equal(valueOf(textOf(value), 'other', [value]), value)
  }
})

test('Aircraft and periods are checked before use', () => {
  assert.equal(icaoAddress('4071a6'), '4071A6')
  assert.equal(icaoAddress('../status'), undefined)
  const now = 1.8e9
  assert.deepEqual(periodOf('1799990000', '3600', now), { start: 1799990000, duration: 3600 })
  for (const [start, length] of [[null, null], ['1799990000', null], ['1900000000', '60'], ['5', '60'], ['1799990000', '9999999']]) {
    assert.equal(periodOf(start, length, now), null)
  }
})

// A browser's history, whose steps are told of later, as in a browser.
function browser(...hashes) {
  const entries = hashes.map(hash => ({ hash, state: null }))
  let at = entries.length - 1
  const events = new EventTarget()
  const go = async by => {
    await null
    at += by
    events.dispatchEvent(new Event('popstate'))
    events.dispatchEvent(new Event('hashchange'))
  }
  globalThis.sessionStorage = { getItem: () => null, setItem() {} }
  globalThis.window = {
    location: { get hash() { return entries[at].hash } },
    history: {
      get state() { return entries[at].state }, back: () => go(-1),
      pushState(state, _, hash) { entries.splice(++at, Infinity, { hash, state }) },
      replaceState(state, _, hash) { entries[at] = { hash, state } },
    },
    addEventListener: (...a) => events.addEventListener(...a), removeEventListener: (...a) => events.removeEventListener(...a),
  }
  return { go, look: () => [entries.map(e => e.hash).join(' '), at] }
}

test('Back from unsaved changes leaves the history as it was, whatever the answer', async () => {
  const { go, look } = browser('#/live', '#/map', '#/settings')
  const { address, askBeforeLeaving, subscribe } = await import('./address.js')
  const { onQuestion } = await import('./confirm.js')
  const settled = () => new Promise(resolve => setTimeout(resolve, 5))
  const answers = [false, true]
  let asked = 0
  onQuestion(({ resolve }) => { asked++; resolve(answers.shift()) })
  assert.equal(address().page, 'settings')
  const unsubscribe = subscribe(() => {})
  askBeforeLeaving('Discard?')

  await go(-1)
  await settled()
  assert.deepEqual([asked, address().page, look()], [1, 'settings', ['#/live #/map #/settings', 2]])

  await go(-1)
  await settled()
  assert.deepEqual([asked, address().page, look()], [2, 'map', ['#/live #/map #/settings', 1]])

  await go(-1)
  assert.deepEqual([asked, address().page, look()[1]], [2, 'live', 0])
  unsubscribe()
})
