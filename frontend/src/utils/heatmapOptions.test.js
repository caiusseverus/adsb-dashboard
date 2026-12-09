import assert from 'node:assert/strict'
import test from 'node:test'

test('heatmap options are loaded on demand, retried, and refreshed after expiry', async t => {
  const hour = 60 * 60 * 1000
  let now = 0
  t.mock.method(Date, 'now', () => now)
  const fetchMock = t.mock.method(globalThis, 'fetch', async () => ({ ok: false, status: 503 }))
  const { loadHeatmapOptions } = await import('./heatmapOptions.js')
  assert.equal(fetchMock.mock.callCount(), 0)

  const failed = loadHeatmapOptions()
  assert.equal(loadHeatmapOptions(), failed)
  await assert.rejects(failed, /HTTP 503/)

  fetchMock.mock.mockImplementation(async () => ({
    ok: true,
    json: async () => ({ types: ['C172', 'A320'], operators: ['United', 'Delta'] }),
  }))
  const retried = loadHeatmapOptions()
  // An in-flight request stays shared even if it lasts beyond the cache lifetime.
  now = hour
  assert.equal(loadHeatmapOptions(), retried)
  assert.deepEqual(await retried, { types: ['A320', 'C172'], operators: ['Delta', 'United'] })
  now = 2 * hour - 1
  assert.equal(loadHeatmapOptions(), retried)
  assert.equal(fetchMock.mock.callCount(), 2)
  assert.deepEqual(fetchMock.mock.calls[1].arguments, ['/api/history/heatmap/options'])

  now = 2 * hour
  fetchMock.mock.mockImplementation(async () => ({
    ok: true,
    json: async () => ({ types: ['A320'], operators: ['New operator'] }),
  }))
  const refreshed = loadHeatmapOptions()
  assert.equal(loadHeatmapOptions(), refreshed)
  assert.deepEqual(await refreshed, { types: ['A320'], operators: ['New operator'] })
  assert.equal(fetchMock.mock.callCount(), 3)
})
