import assert from 'node:assert/strict'
import { test } from 'node:test'
import { assessReply, residualTiming, verificationStats, verificationWindow } from './verification.js'
import { codeRadars } from './radarList.js'

const receiver = { lat: 51, lon: 0 }
const reply = { bearing_deg: 0, range_nm: 40, arrival_us: 1_000_000 }
function model(offsetDeg, id = 'A') {
  return { id, ...receiver, beam: { epochUs: 0, offsetDeg, periodUs: 4_000_000, usable: true } }
}

test('uses the beam at arrival and wraps timing across north, negative for late', () => {
  const late = assessReply({ ...reply, bearing_deg: 359 }, [model(271)], receiver)
  assert.equal(late.status, 'unique')
  assert.equal(late.match.predicted, 1)
  assert.ok(Math.abs(late.match.error + 2) < 1e-9)
  const early = assessReply({ ...reply, bearing_deg: 1 }, [model(269)], receiver)
  assert.ok(Math.abs(early.match.error - 2) < 1e-9)
})

test('assesses from the radar site, independent of receiver bearing', () => {
  const radar = { ...model(90), lat: 52 }
  const result = assessReply(reply, [radar], receiver)
  assert.ok(result.latitude > 51 && result.latitude < 52)
  assert.equal(result.longitude, 0)
  assert.equal(result.match.observed, 180)
  assert.equal(result.match.error, 0)
})

test('all beams within tolerance count, including tied beams and both boundaries', () => {
  const radars = [model(300), model(264, 'B'), model(276, 'C')]
  const result = assessReply(reply, radars, receiver)
  assert.equal(result.status, 'ambiguous')
  assert.deepEqual(result.candidates.map(item => item.radar.id), ['B', 'C'])
  assert.equal(result.comparisons.length, 3)
  const stricter = assessReply(reply, radars, receiver, 5)
  assert.equal(stricter.status, 'miss')
  assert.equal(stricter.match.error, 6)
})

test('unavailable inputs produce unassessed replies, even if previous positions exist', () => {
  const stale = model(270)
  stale.beam.usable = false
  for (const result of [
    assessReply(reply, [stale], receiver),
    assessReply(reply, [], receiver),
    assessReply(reply, [model(270)], null),
    assessReply({ ...reply, arrival_us: null }, [model(270)], receiver),
    assessReply({ ...reply, range_nm: null }, [model(270)], receiver),
  ]) {
    assert.equal(result.status, 'unassessed')
    assert.equal(result.match, null)
    assert.equal(verificationStats([result]), null)
  }
  assert.equal(assessReply(reply, [stale, model(270, 'B')], receiver).status, 'unique')
})

test('single-radar statistics include misses and omit unassessed observations', () => {
  const replies = [1, -3, 6, 30].map(error => assessReply(reply, [model(270 + error)], receiver))
  replies.push(assessReply(reply, [], receiver))
  const stats = verificationStats(replies)
  assert.deepEqual(stats.shares, [0.25, 0.5, 0.75])
  assert.equal(stats.medianAbs, 4.5)
  assert.equal(stats.p95, 30)
  assert.ok(stats.bias > -9 && stats.bias < -8)
})

test('bias near the wrap boundary stays near 180°, and opposite directions cancel', () => {
  const stats = errors => verificationStats(errors.map(error => ({ match: { error } })))
  assert.equal(stats([179, -179]).bias, 180)
  assert.equal(stats([90, -90]).bias, null)
})

test('replay retains the original beam, keeps delayed replies and separates trail from accuracy', () => {
  const first = model(270)
  const second = model(90)
  const revisions = [{ start: 0, confirmedCount: 1, radars: [first] }, { start: 4e6, confirmedCount: 1, radars: [second] }]
  const rows = [1e6, 5e6, 2e6, 6e6].map(arrival_us => ({ ...reply, arrival_us }))
  const options = {
    rows, revisions, nowUs: 5e6, start: 0, trailUs: 3e6, focus: second,
    assess: (event, revision) => assessReply(event, revision.radars, receiver),
  }
  const result = verificationWindow(options)
  assert.deepEqual(result.summary.map(e => e.match.radar), [first, second, first])
  assert.equal(result.singleListed, true)
  assert.deepEqual(result.events.map(e => e.arrival_us), [5e6, 2e6])
  assert.deepEqual(verificationWindow({ ...options, nowUs: 1e6 }).events.map(e => e.status), ['unique'])
  const incomplete = verificationWindow({ ...options, revisions: [{ start: 0, confirmedCount: 2, radars: [first] }] })
  assert.equal(incomplete.singleListed, false)
  const shared = verificationWindow({ ...options, revisions: [{ start: 0, confirmedCount: 2, radars: [first, model(270, 'B')] }],
    isolate: true, focus: first })
  assert.equal(shared.singleListed, false)
  assert.deepEqual(shared.events.map(e => e.status), ['ambiguous'])
  assert.equal(shared.summary.length, 3)
})

test('signed residual keeps physical early, late and opposite labels', () => {
  assert.equal(residualTiming(-1.25), 'late')
  assert.equal(residualTiming(1.25), 'early')
  assert.equal(residualTiming(0), 'aligned')
  assert.equal(residualTiming(180), 'opposite')
  const opposite = assessReply(reply, [model(90)], receiver)
  assert.equal(opposite.match.error, 180)
  assert.equal(residualTiming(opposite.match.error), 'opposite')
})

test('a seventh matching beam is included and preserves ambiguity', () => {
  const rows = Array.from({ length: 8 }, (_, i) => ({
    id: i + 101, iid: 4, number: i + 1, confirmed: true,
    place: { ...receiver, source: 'fits' },
    sync: {
      usable: true, origin: { ...receiver, source: 'fits', generation: '1', adopted_at: 100 },
      period_s: 4, phase_epoch_us: 1e6, phase_offset_deg: i === 0 || i === 6 ? 0 : 90,
    },
  }))
  const result = assessReply(reply, codeRadars(rows, 4), receiver)
  assert.equal(result.comparisons.length, 8)
  assert.equal(result.status, 'ambiguous')
  assert.deepEqual(result.candidates.map(item => item.radar.id), [101, 107])
})

test('a single listed classification requires observed rows and never asserts independent identity', () => {
  const radar = model(270)
  const options = {
    rows: [], revisions: [{ start: 0, confirmedCount: 1, radars: [radar] }],
    start: 0, nowUs: 1e6, trailUs: 1e6, focus: radar,
    assess: (event, revision) => assessReply(event, revision?.radars, receiver),
  }
  assert.equal(verificationWindow(options).singleListed, false)
  const result = verificationWindow({ ...options, rows: [reply] })
  assert.equal(result.singleListed, true)
  assert.equal('independent' in result, false)
})
