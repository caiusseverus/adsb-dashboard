import test from 'node:test'
import assert from 'node:assert/strict'
import { groundDensity, lineAlpha, matchingTracks, pathSegments, pathWindows, shadowCells, topNames, callsignAt, pathLine } from './coverageTracks.js'
import { emptyFilters } from './coverageFilters.js'

const track = (icao, points, extra = {}) => ({ icao, points, ...extra })

test('a filtered position breaks the path instead of being bridged', () => {
  const points = [[0,90,10,5000,0],[60,90,15,5000,0],[120,90,20,9000,0],[180,90,25,5000,0],[240,90,30,5000,0]]
  const [path] = pathSegments([track('A', points)], { ...emptyFilters, max_alt: '6000' })
  assert.deepEqual(path.segments.map(([a, b]) => [a[0], b[0]]), [[0,60],[180,240]])
  assert.equal(pathSegments([track('A', points)], { ...emptyFilters, icao: 'B' }).length, 0)
})

test('density fills cells between samples and counts a circling path once', () => {
  const line = pathSegments([track('A', [[0,90,1,5000,0],[60,90,19,5000,0]])], emptyFilters)
  assert.deepEqual([...groundDensity(line, 4).keys()].map(k => +k.split(',')[0]).sort(), [0,1,2,3,4])
  const hold = pathSegments([track('B', Array.from({ length: 40 }, (_, i) => [i * 60, 45, 2 + i % 2, 5000, 0]))], emptyFilters)
  assert.deepEqual([...groundDensity(hold, 4)], [['0,0',1]])
  assert.equal(groundDensity([...hold, ...hold], 4).get('0,0'), 2)
})

test('busy cells fade each line but still look busier in total', () => {
  assert.ok(lineAlpha(1) > lineAlpha(20))
  assert.ok(20 * lineAlpha(20) > lineAlpha(1))
  assert.ok(lineAlpha(1e6) >= 0.012)
})

test('adjacent shadow cells agree at their shared edge', () => {
  const [a, b] = shadowCells(new Map([['0,0', 10], ['1,0', 3]]))
  assert.equal(a[3], b[2])
  assert.equal(a[4], b[5])
})

test('names rank by aircraft, not by the number of path pieces', () => {
  const tracks = [track('A', [], { operator: 'X' }), track('A', [], { operator: 'X' }),
    track('B', [], { operator: 'Y' }), track('C', [], { operator: 'Y' }), track('D', [])]
  assert.deepEqual(topNames(tracks, 'operator'), ['Y','X'])
})

test('colour names rank only what the filters leave visible', () => {
  const low = [[0,90,10,5000,0]], high = [[0,90,10,35000,0]]
  const tracks = [
    ...Array.from({ length: 11 }, (_, i) => [0, 1].map(n =>
      track(`C${i}-${n}`, high, { type_code: 'AIRLINER' + i, military: false }))).flat(),
    track('M1', low, { type_code: 'HAWK', military: true }),
    track('M2', high, { type_code: 'A400', military: true })]
  const names = filters => topNames(matchingTracks(tracks, { ...emptyFilters, ...filters }), 'type_code')
  assert.ok(!names({}).includes('HAWK'))
  assert.deepEqual(names({ military: true }), ['HAWK','A400'])
  assert.deepEqual(names({ military: true, max_alt: '6000' }), ['HAWK'])
})

test('path periods split into daily requests that overlap by one sample', () => {
  assert.deepEqual(pathWindows(1e6, 1), [[1e6 - 3600, 1e6]])
  assert.deepEqual(pathWindows(1e6, 24), [[1e6 - 86400, 1e6]])
  assert.deepEqual(pathWindows(1e6, 72), [
    [1e6 - 259200, 1e6 - 172800], [1e6 - 172860, 1e6 - 86400], [1e6 - 86460, 1e6]])
})

test('a drawn line leads back to its track and the callsign in use', () => {
  const track = { icao: 'A', callsigns: [[-900, 'ONE1'], [4100, 'TWO2']] }
  const paths = [{ track, segments: ['a', 'b'] }, { track: { icao: 'B' }, segments: ['c'] }]
  assert.deepEqual(pathLine(paths, 1), { track, segment: 'b' })
  assert.equal(pathLine(paths, 2).track.icao, 'B')
  assert.equal(pathLine(paths, 3), undefined)
  assert.equal(callsignAt(track, 100), 'ONE1')
  assert.equal(callsignAt(track, 5000), 'TWO2')
  assert.equal(callsignAt({ icao: 'C' }, 0), undefined)
})
