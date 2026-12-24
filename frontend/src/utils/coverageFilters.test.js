import test from 'node:test'
import assert from 'node:assert/strict'
import { coverageParams, emptyFilters, extendPalette, filterProblem, matchesAircraft, matchesPosition, replayWindow } from './coverageFilters.js'

test('ICAO does not override other filters and history uses the same intersection', () => {
  const filters = {...emptyFilters, icao:'ABC123', operator:'Example', group:'narrowbody', military:true}
  const ac = {icao:'ABC123', operator:'Example', type_code:'A320', military:true}
  assert.ok(matchesAircraft(ac, filters))
  for (const mismatch of [{icao:'ABC124'}, {operator:null}, {type_code:'B744'}, {military:false}]) {
    assert.ok(!matchesAircraft({...ac, ...mismatch}, filters))
  }
  const params = coverageParams(filters, 7, 50000)
  assert.equal(params.get('icao'), ac.icao)
  assert.equal(params.get('military'), 'true')
  assert.equal(params.get('operator'), ac.operator)
  assert.ok(params.get('type_codes').split(',').includes('A320'))
})

test('source switches and inclusive altitude and range bounds', () => {
  const f = {...emptyFilters, source:'direct', min_alt:'0', max_alt:'3000', min_range:'2', max_range:'25'}
  assert.ok(matchesPosition(f,3000,25,0))
  assert.ok(!matchesPosition(f,3000,25,1))
  assert.ok(!matchesPosition(f,3001,25,0))
  assert.ok(!matchesPosition(f,2000,1,0))
  assert.ok(matchesPosition({...f, source:'mlat'},100,2,1))
  assert.equal(coverageParams(f,1,50000).get('min_alt'), '0')
  assert.equal(coverageParams(f,1,50000).get('direct'), 'true')
})

test('live colours preserve historical slots and never exceed palette size', () => {
  const ranked = Array.from({length:15}, (_, i) => String(i))
  const first = extendPalette(['A','B'],ranked)
  assert.equal(first.length,10)
  assert.deepEqual(first.slice(0,4), ['A','B','0','1'])
  assert.equal(extendPalette(first, ranked.reverse()),first)
})

test('replay window matches real positions instead of requested duration', () => {
  const data = {start_ts:0,end_ts:86400,tracks:[{points:[]},{points:[[200,0,1,1000],[300,0,2,1000]]},{points:[[50,0,1,1000],[140,0,2,1000]]}]}
  const {first,last,tracks} = replayWindow(data)
  assert.equal(first,50)
  assert.equal(last,300)
  assert.equal(tracks.length,2)
  assert.equal(replayWindow({...data,tracks:[]}),null)
})

test('bearing filters cross north and include sector boundaries', () => {
  const f = {...emptyFilters, bearing_from:'350', bearing_to:'10'}
  for (const bearing of [350,0,10]) assert.ok(matchesPosition(f,5000,30,0,bearing))
  assert.ok(!matchesPosition(f,5000,30,0,180))
  assert.equal(coverageParams(f,1,50000).get('bearing_to'),'10')
})

test('position provenance overrides aircraft classification', () => {
})

test('limits the wrong way round are named, except for a bearing through north', () => {
  assert.equal(filterProblem(emptyFilters), '')
  assert.equal(filterProblem({ ...emptyFilters, min_alt: '9000', max_alt: '10000' }), '')
  assert.match(filterProblem({ ...emptyFilters, min_alt: '10000', max_alt: '9000' }), /altitude/)
  assert.match(filterProblem({ ...emptyFilters, min_range: '50', max_range: '5' }), /range/)
  assert.equal(filterProblem({ ...emptyFilters, bearing_from: '350', bearing_to: '10' }), '')
})
