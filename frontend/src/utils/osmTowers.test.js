import assert from 'node:assert/strict'
import test from 'node:test'
import { classifyTags, countFeatures, describeTags, markSvg, overpassQuery, parseOverpass, summariseFeatures } from './osmTowers.js'

test('asks Overpass for every radar tagging within the view', () => {
  const query = overpassQuery({ south: 49.6, west: -1.5, north: 49.7, east: -1.4 })
  assert.match(query, /\[bbox:49\.60000,-1\.50000,49\.70000,-1\.40000\]/)
  for (const tag of ['"tower:type"="radar"', '"military"="radar"', '"aeroway"="radar"', '"building"="radome"', '"man_made"="tower"', '["radar"]']) {
    assert.ok(query.includes(tag), tag)
  }
  assert.match(query, /out tags center 500;$/)
})

test('sorts tags into radar, tower and name-only, and drops what cannot be a radar', () => {
  assert.deepEqual(classifyTags({ man_made: 'tower', 'tower:type': 'radar' }), { kind: 'radar', why: 'tower:type=radar' })
  assert.deepEqual(classifyTags({ man_made: 'tower', 'tower:type': 'communication', 'tower:construction': 'dome' }), { kind: 'radar', why: 'tower:construction=dome' })
  assert.equal(classifyTags({ military: 'radar' }).kind, 'radar')
  assert.equal(classifyTags({ radar: 'NEXRAD' }).why, 'radar=NEXRAD')
  assert.deepEqual(classifyTags({ man_made: 'tower', 'tower:type': 'communication' }), { kind: 'tower', why: 'tower, communication' })
  assert.deepEqual(classifyTags({ man_made: 'tower' }), { kind: 'tower', why: 'tower' })
  assert.equal(classifyTags({ man_made: 'tower', 'tower:type': 'bell_tower' }), null)
  assert.deepEqual(classifyTags({ name: 'Radar station', landuse: 'military' }), { kind: 'named', why: 'name only' })
  assert.equal(classifyTags({ highway: 'speed_camera', name: 'Radar D83' }), null)
  assert.equal(classifyTags({ amenity: 'toilets', name: 'RADAR key toilet' }), null)
  assert.equal(classifyTags({ building: 'yes' }), null)
})

test('reads nodes and ways from an Overpass answer, once each, radars first', () => {
  const answer = {
    elements: [
      { type: 'node', id: 1, lat: 49.65, lon: -1.47, tags: { man_made: 'tower' } },
      { type: 'way', id: 2, center: { lat: 49.64, lon: -1.46 }, tags: { building: 'radome', name: 'Radome' } },
      { type: 'way', id: 2, center: { lat: 49.64, lon: -1.46 }, tags: { building: 'radome' } },
      { type: 'node', id: 3, lat: 49.6, lon: -1.4, tags: { highway: 'speed_camera', name: 'Radar' } },
      { type: 'relation', id: 4, tags: { military: 'radar' } },
    ],
  }
  const features = parseOverpass(answer)
  assert.deepEqual(features.map(feature => [feature.id, feature.kind]), [['way/2', 'radar'], ['node/1', 'tower']])
  assert.deepEqual(features[0].lines, ['Radome', 'Matched: building=radome', 'building=radome'])
})

test('describes a feature by name, match and its telling tags', () => {
  assert.deepEqual(
    describeTags({ name: 'Mast', operator: 'NATS', man_made: 'tower', 'tower:type': 'radar', height: '30' }, 'tower:type=radar'),
    ['Mast', 'Matched: tower:type=radar', 'operator=NATS', 'tower:type=radar', 'man_made=tower', 'height=30'],
  )
  assert.equal(describeTags({}, 'tower')[0], 'Unnamed')
})

test('counts each kind and notes an empty or cut-short answer', () => {
  const features = [{ kind: 'radar' }, { kind: 'tower' }, { kind: 'tower' }, { kind: 'named' }]
  assert.deepEqual(countFeatures(features), { radar: 1, tower: 2, named: 1 })
  assert.equal(summariseFeatures([]), 'No towers or radar tags in view')
  assert.equal(summariseFeatures(features), '')
  assert.match(summariseFeatures(features, true), /First 500 only; zoom in for all/)
})

test('draws each kind as its own outlined shape', () => {
  for (const kind of ['radar', 'tower', 'named']) assert.match(markSvg(kind), /^<svg [^>]*>.*stroke="#0d131a".*<\/svg>$/)
  assert.match(markSvg('tower'), /fill="#ffffff"/)
})
