import test from 'node:test'
import assert from 'node:assert/strict'
import { normalizeTimingEvent } from '../hooks/useTimingEventBuffer.js'
import { metrics } from './messageMetrics.js'
import { fieldFrame } from './messageField.js'
import { colourScale, plotAxis, presets, restorePlot } from './messagePlot.js'
import { NEUTRAL } from './theme.js'

const event = { seq: 1, arrival_us: 2000000, df: 11, iid: 0, icao: 'ABC123', msg_len: 7, source_class: 4,
  bearing_deg: 355, range_nm: 85, position_age_s: 0, signal_dbfs: -27,
  altitude_ft: 31000, ground_speed_kt: 429.5, track_deg: 90, vertical_rate_fpm: -944,
  interval_us: 13572, elevation_deg: 2.14, slant_range_nm: 85.19 }
const settings = { ...presets[0].settings, minBearing: 0, maxBearing: 360, seconds: 3, persistenceUs: 3000000,
  bounds: {}, colours: {}, fixed: '#123456' }
const frame = (patch, events = [event]) => fieldFrame({ events }, 3000000, { ...settings, ...patch })

test('all Cartesian combinations, including categorical lanes, project valid points', () => {
  const axes = Object.keys(metrics).filter(k => !metrics[k].colourOnly)
  for (const x of axes) for (const y of axes) {
    if (x === y) continue
    const f = frame({ x, y })
    assert.equal(f.events.length, 1)
    const axis = plotAxis(x, settings, f, 100)
    const v = axis.fraction(event)
    assert.ok(v >= 0 && v <= 1, x)
    if (metrics[x].format) assert.equal(axis.labels[0], metrics[x].format(metrics[x].read(event)))
  }
})

test('presets round trip and previous settings preserve geometry, axes and filters', () => {
  for (const p of presets) assert.deepEqual(restorePlot(p.settings, {}), p.settings)
  const legacy = mode => restorePlot({ mode, projection: 'cartesian', icao: 'ABC', colour: 'signal' }, settings)
  assert.equal(legacy('range-rate').projection, 'histogram')
  assert.equal(legacy('iid-time').y, 'iid')
  assert.equal(legacy('iid-time').icao, 'ABC')
  assert.equal(restorePlot({ ...settings, projection: 'polar', x: 'range' }, settings), settings)
  assert.equal(restorePlot({ ...settings, projection: 'polar', x: 'bearing', y: 'df' }, settings), settings)
})

test('missing data is neutral for colour, excluded when required by an axis or filter', () => {
  const e = { ...event, range_nm: null, bearing_deg: null }
  const patch = { x: 'df', y: 'length', colour: 'range' }
  assert.deepEqual(frame(patch, [e]).events, [e])
  assert.equal(colourScale({ ...settings, ...patch }).point(e), NEUTRAL)
  assert.equal(frame({ ...patch, y: 'range' }, [e]).missing, 1)
  assert.equal(frame({ ...patch, minRange: 0 }, [e]).missing, 1)
  for (const filter of [{ minTime: 2 }, { maxTime: 0 }, { minRange: 90 }, { maxSignal: -28 }, { minAge: 1 }]) {
    assert.equal(frame({ ...patch, ...filter }).outside, 1)
  }
})

test('polar reversal, zero signal, wrapped sectors and clipping use the same data window', () => {
  const polar = { ...settings, projection: 'polar', x: 'bearing', y: 'signal', reverse: true }
  const f = frame(polar)
  assert.equal(plotAxis('signal', polar, f).fraction(event), 0.6)
  assert.equal(plotAxis('signal', { ...polar, minSignal: 0 }, f).fraction({ signal_dbfs: 0 }), 0)
  const axis = plotAxis('bearing', { ...settings, minBearing: 350, maxBearing: 10 }, f)
  assert.equal(axis.fraction({ bearing_deg: 5 }), 0.75)
  assert.equal(axis.tick(0.5), '0')
  assert.equal(frame({ bounds: { time: [0, 0.5] } }).clipped, 1)
  assert.equal(frame({ bounds: { signal: [-10, 0] } }).events.length, 1)
})

test('all colour modes are stable, bearing wraps, manual ranges clamp and fixed colour is exact', () => {
  for (const colour of Object.keys(metrics)) {
    const scale = colourScale({ ...settings, colour })
    const v = scale.point(event, 3000000)
    assert.ok(v && v !== NEUTRAL, colour)
    assert.equal(v, colourScale({ ...settings, colour }).point(event, 3000000))
  }
  const compass = colourScale({ ...settings, colour: 'bearing' })
  assert.equal(compass.point({ bearing_deg: 0 }), compass.point({ bearing_deg: 360 }))
  const range = colourScale({ ...settings, colour: 'range', colours: { range: [10, 50] } })
  assert.equal(range.point(event), range.point({ range_nm: 50 }))
  assert.equal(colourScale({ ...settings, colour: 'fixed' }).point(event), settings.fixed)
})

test('automatic signal limits expand and hidden Cartesian bearing limits do not clip a polar plot', () => {
  const weak = { ...event, signal_dbfs: -61 }
  const polar = { ...settings, projection: 'polar', x: 'bearing', y: 'signal', bounds: { bearing: [0, 180] } }
  const f = frame(polar, [weak])
  assert.deepEqual(f.events, [weak])
  assert.equal(plotAxis('signal', polar, f).min, -61)
  assert.equal(frame({ ...polar, projection: 'cartesian' }, [weak]).clipped, 1)
})

test('timing tuples preserve motion at receipt, including zeroes and microsecond intervals', () => {
  const raw = [1, 2000000, 11, 7, -27, 4, 'abc123', 355, 85, 0, 0]
  const motion = [31000, 429.5, 90, -944, 13572, 2.14, 85.19]
  assert.deepEqual(normalizeTimingEvent([...raw, ...motion]), event)
  const missing = normalizeTimingEvent(raw)
  const zero = normalizeTimingEvent([...raw, ...motion.map(() => 0)])
  for (const key of ['altitude', 'speed', 'track', 'verticalRate', 'interval', 'elevation', 'slant']) {
    assert.equal(metrics[key].read(missing), null, key)
    assert.equal(metrics[key].read(zero), 0, key)
    assert.equal(frame({ y: key }, [missing]).missing, 1, key)
    assert.equal(frame({ colour: key }, [missing]).events.length, 1, key)
    assert.equal(colourScale({ ...settings, colour: key }).point(missing), NEUTRAL, key)
  }
  assert.equal(metrics.interval.read(event), 13.572)
  assert.equal(metrics.interval.read({ interval_us: 1 }), 0.001)
})

test('motion filters apply off-axis, include endpoints, and distinguish age from interval', () => {
  for (const patch of [
    { minAltitude: 31001 }, { maxSpeed: 429 }, { minTrack: 340, maxTrack: 5 },
    { minVerticalRate: 0 }, { maxInterval: 13.571 }, { maxElevation: 2 }, { minSlant: 86 },
  ]) assert.equal(frame(patch).outside, 1, JSON.stringify(patch))
  const inclusive = {
    maxAltitude: 31000, minSpeed: 429.5, minTrack: 90, maxTrack: 180,
    maxVerticalRate: -944, minInterval: 13.572, maxInterval: 13.572, minElevation: 2.14, maxSlant: 85.19,
  }
  assert.deepEqual(frame(inclusive).events, [event])
  assert.equal(frame({ maxSpeed: 0 }, [{ ...event, ground_speed_kt: null }]).missing, 1)
})

test('track can cross north independently of bearing and keeps a full compass in polar mode', () => {
  const e = { ...event, track_deg: 5, bearing_deg: null }
  const options = { ...settings, x: 'track', y: 'speed', minTrack: 350, maxTrack: 10 }
  const f = frame(options, [e])
  assert.deepEqual(f.events, [e])
  const axis = plotAxis('track', options, f)
  assert.equal(axis.tick(0.5), '0')
  assert.equal(axis.fraction(e), 0.75)
  const polar = { ...options, projection: 'polar', bounds: { track: [90, 180] } }
  assert.deepEqual(frame(polar, [e]).events, [e])
  assert.equal(restorePlot(polar, settings).x, 'track')
  assert.equal(restorePlot({ ...polar, y: 'verticalRate' }, settings), settings)
  const scale = colourScale({ ...settings, colour: 'track' })
  assert.equal(scale.point({ track_deg: 0 }), scale.point({ track_deg: 360 }))
})

test('motion scales include signed measurements and put the zenith at the centre of a sky view', () => {
  const sky = presets.find(p => p.settings.y === 'elevation').settings
  const e = { ...event, altitude_ft: -100, elevation_deg: -0.5, interval_us: 1 }
  const f = frame(sky, [e])
  const radius = plotAxis('elevation', { ...settings, ...sky }, f)
  assert.equal(radius.fraction({ elevation_deg: 90 }), 0)
  assert.ok(radius.fraction(e) <= 1 && radius.fraction(e) > 0.9)
  assert.equal(plotAxis('verticalRate', settings, f).fraction({ vertical_rate_fpm: 0 }), 0.5)
  assert.ok(plotAxis('altitude', settings, f).fraction(e) >= 0)
  assert.equal(plotAxis('interval', settings, f).tick(1), '0.001')
})

test('message interval labels retain sub-microsecond Beast ticks', () => {
  const options = { ...settings, y: 'interval', bounds: { interval: [0, 0.001] } }
  const e = { ...event, interval_us: 0.083 }
  const axis = plotAxis('interval', options, frame(options, [e]))
  assert.equal(axis.tick(axis.fraction(e)), '0.000083')
})
