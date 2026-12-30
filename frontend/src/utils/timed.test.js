import assert from 'node:assert/strict'
import test from 'node:test'
import { poll, within } from './timed.js'

const pause = ms => new Promise(resolve => setTimeout(resolve, ms))
const stalled = signal => new Promise((_, reject) => signal.addEventListener('abort', () => reject(new Error('ended'))))

function page() {
  const listeners = new Set()
  globalThis.document = { hidden: false, addEventListener: (_, f) => listeners.add(f), removeEventListener: (_, f) => listeners.delete(f) }
  return { listeners, show(visible) { document.hidden = !visible; for (const f of listeners) f() } }
}

test('A stalled read ends after its time, or when it is no longer wanted', async () => {
  await assert.rejects(within(10, undefined, stalled), /ended/)
  const outer = new AbortController()
  const read = within(60_000, outer.signal, stalled)
  outer.abort()
  await assert.rejects(read, /ended/)
  await assert.rejects(within(60_000, outer.signal, async signal => { signal.throwIfAborted() }))
  assert.equal(await within(60_000, undefined, async () => 5), 5)
})

test('Reads follow each other, also after a slow or a failed one', async () => {
  page()
  let running = 0, most = 0, n = 0
  const got = [], failed = []
  const stop = poll(async signal => {
    most = Math.max(most, ++running)
    const mine = ++n
    try {
      if (mine === 2) await stalled(signal)
      await pause(mine === 1 ? 15 : 1)
      return mine
    } finally { running-- }
  }, { ms: 1, timeoutMs: 40, onData: x => got.push(x), onError: e => failed.push(e.message) })
  await pause(150)
  stop()
  const count = got.length
  await pause(20)
  assert.equal(most, 1)
  assert.deepEqual([got[0], got[1], failed], [1, 3, ['ended']])
  assert.equal(got.length, count, 'nothing after the stop')
})

test('A hidden page rests, and reads at once when it is seen again', async () => {
  const { show, listeners } = page()
  let n = 0
  document.hidden = true
  const stop = poll(async () => ++n, { ms: 1, onData: () => {} })
  await pause(10)
  assert.equal(n, 0)
  show(true)
  await pause(10)
  assert.ok(n > 1)
  stop()
  assert.equal(listeners.size, 0)
})
