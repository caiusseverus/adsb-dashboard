import test from 'node:test'
import assert from 'node:assert/strict'
import { codePeriods, repeatReference, foldArrivals, pointOpacity, radarChoices, defaultChoice } from './timingRotation.js'

test("each code's periods are its found radars', for codes a fold can be drawn for", () => {
  const radar = (id, iid, extra = {}) => ({ id, iid, confirmed: true, period_s: 4, sync: null, ...extra })
  const tracks = [radar(1, 0), radar(2, 7), radar(3, 7, { period_s: 4.8, sync: { usable: true, period_s: 4.801 } }), radar(4, 16), radar(5, 80),
    radar(6, 9, { confirmed: false }), radar(7, 5, { period_s: null })]
  const periods = codePeriods(tracks)
  assert.deepEqual([...periods.keys()], [7])
  assert.deepEqual(periods.get(7).map(choice => [choice.id, choice.period_s, choice.period_source]), [[2, 4, 'fit'], [3, 4.801, 'sync']])
  assert.equal(codePeriods(null).size, 0)
})

test('dots align across turns and stay fixed through period refinements', () => {
  const first = foldArrivals(null, [1e6, 3e6, 5e6], 6e6, 5, 2e6)
  assert.deepEqual([...first.points.values()].map(p => p.x), [0.5, 0.5, 0.5])
  assert.notEqual(first.points.get(1e6).y, first.points.get(3e6).y)
  const next = foldArrivals(first, [3e6, 5e6, 6e6], 7e6, 5, 2000100)
  assert.equal(next.points.get(3e6), first.points.get(3e6))
  assert.equal(next.points.get(6e6).x, 0)
  assert.equal(next.points.has(1e6), false)
  assert.deepEqual([-1, 0, 5, 10, 15].map(age => pointOpacity(age, 10)), [0, 1, 0.5, 0, 0])
})

test('offer only confirmed tracks for this code with usable periods', () => {
  const track = { iid: 7, id: 1, period_s: 4, confirmed: true }
  const other = { ...track, id: 2, period_s: 5 }
  const tracks = [track, other, { ...track, iid: 3 }, { ...track, confirmed: false }, { ...track, period_s: null }]
  const fitted = t => ({ ...t, fit_period_s: t.period_s, period_source: 'fit' })
  assert.deepEqual(radarChoices(tracks, 7), [fitted(track), fitted(other)])
  assert.deepEqual(radarChoices(tracks, 0), [])
  assert.equal(defaultChoice([]), null)
})

test('each radar folds at its own sync period while usable, else its fitted one', () => {
  const synced = { iid: 7, id: 1, period_s: 4, confirmed: true, sync: { usable: true, period_s: 4.0012 } }
  const lost = { ...synced, id: 2, sync: { usable: false, period_s: 4.2 } }
  const [a, b] = radarChoices([lost, synced], 7)
  assert.deepEqual([a.period_s, a.period_source, b.period_s, b.period_source, b.fit_period_s], [4, 'fit', 4.0012, 'sync', 4])
  assert.equal(defaultChoice([a, b]).id, 1, 'the first with a usable sync')
  assert.equal(defaultChoice([a]).id, 2)
})

test('require a recent repeat from the same aircraft and same DF11 code', () => {
  const first = { icao: 'ABC123', df: 11, iid: 7, arrival_us: 1000000 }
  const last = { ...first, arrival_us: 5000000 }
  for (const change of [{ df: 4 }, { iid: 5 }, { icao: 'BBB222' }, { arrival_us: 5200000 }]) {
    assert.equal(repeatReference([first, { ...last, ...change }], 7, 4000000, 6000000), null)
  }
  const burst = [first, { ...first, arrival_us: 1010000 }, last]
  assert.equal(repeatReference(burst, 7, 4000000, 6000000).time, 5000000)
  assert.equal(repeatReference(burst, 7, 4000000, 12000000), null)
})

test('fold heights follow aircraft bursts through interleaving and window expiry', () => {
  const times = [1e6, 1100000, 1200000, 1400001]
  const events = times.map((arrival_us, i) => ({ arrival_us, df: 11, iid: 7, icao: i === 1 ? 'B' : 'A' }))
  const first = foldArrivals(null, times, 2e6, 1, 4e6, events, 7)
  const [a, b, c, d] = first.points.values()
  assert.equal(a.y, c.y)
  assert.notEqual(a.x, c.x)
  assert.notEqual(a.y, b.y)
  assert.notEqual(c.y, d.y)
  const next = foldArrivals(first, times.slice(2), 2150000, 1, 4e6, events, 7)
  assert.equal(next.points.get(1200000).y, a.y)
})
