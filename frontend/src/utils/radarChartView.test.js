import assert from 'node:assert/strict'
import { describe, it } from 'node:test'
import {
  buildResidualChartViewModel,
  downsampleScatterByPixel,
  residualTimeTicks,
} from './radarChartView.js'

const classifyObservation = observation => ({
  classifierInput: observation.sync === true,
})

describe('buildResidualChartViewModel', () => {
  it('counts points recalculated on opening apart from recorded ones', () => {
    const view = buildResidualChartViewModel({
      observations: [
        { icao: 'A', beam_center_us: 120, recomputed: true, source_path: 'recomputed_on_open' },
        { icao: 'A', beam_center_us: 150, recomputed: false, source_path: 'recorded_go_runtime' },
      ],
      df11Dots: [{ icao: 'A', arrival_beast_us: 130, recomputed: true, timing_class: 'late' }],
      windowStartUs: 100,
      windowEndUs: 200,
      selectedIcao: null,
      syncDrivingOnly: false,
      classifyObservation,
    })

    assert.deepEqual(view.sourceCounts, { go: 1, python: 0, holdover: 0, unknown: 0, recomputed: 2 })
  })

  it('filters the window and ICAO while preserving visible and full count semantics', () => {
    const observations = [
      { id: 'before', icao: 'A', beam_center_us: 99, classification: 'inlier', sync: true },
      { id: 'a-sync', icao: 'A', beam_center_us: 100, classification: 'inlier', sync: true, source_path: 'recorded_go_fit', phase_basis: 'go' },
      { id: 'a-nonsync', icao: 'A', beam_center_us: 150, classification: 'soft', sync: false, source_path: 'recorded_python_fit', phase_basis: 'python' },
      { id: 'a-rejected', icao: 'A', beam_center_us: 200, classification: 'rejected', sync: true, source_path: 'recorded_burst_alignment', phase_basis: '' },
      { id: 'other-icao', icao: 'B', beam_center_us: 150, classification: 'inlier', sync: true },
      { id: 'after', icao: 'A', beam_center_us: 201, classification: 'inlier', sync: true },
    ]
    const df11Dots = [
      { id: 'early', icao: 'A', arrival_beast_us: 100, timing_class: 'early', residual_source: 'go_evidence', phase_basis: 'go' },
      { id: 'on-time', icao: 'A', arrival_beast_us: 150, timing_class: 'on_time', residual_source: 'python_fit', phase_basis: 'python' },
      { id: 'late', icao: 'A', arrival_beast_us: 200, timing_class: 'late', residual_source: '', phase_basis: null },
      { id: 'other', icao: 'B', arrival_beast_us: 150, timing_class: 'late' },
    ]

    const view = buildResidualChartViewModel({
      observations,
      df11Dots,
      windowStartUs: 100,
      windowEndUs: 200,
      selectedIcao: 'A',
      syncDrivingOnly: true,
      classifyObservation,
    })

    assert.deepEqual(view.allObservations.map(row => row.id), ['a-sync', 'a-nonsync', 'a-rejected'])
    assert.deepEqual(view.visibleObservations.map(row => row.id), ['a-sync', 'a-rejected'])
    assert.deepEqual(view.allDf11Dots.map(row => row.id), ['early', 'on-time', 'late'])
    assert.deepEqual(view.visibleDf11Dots, [])
    assert.deepEqual(
      {
        inlier: view.inlierCount,
        soft: view.softCount,
        rejected: view.rejectedCount,
        sync: view.syncDrivingCount,
        nonSync: view.nonSyncDrivingCount,
      },
      { inlier: 1, soft: 0, rejected: 1, sync: 2, nonSync: 0 },
    )
    assert.deepEqual(
      {
        inlier: view.fullInlierCount,
        soft: view.fullSoftCount,
        rejected: view.fullRejectedCount,
        sync: view.fullSyncFitCount,
        nonSync: view.fullNonSyncBurstCount,
      },
      { inlier: 1, soft: 1, rejected: 1, sync: 2, nonSync: 1 },
    )
    assert.deepEqual(
      [view.fullDfEarlyCount, view.fullDfOnTimeCount, view.fullDfLateCount],
      [1, 1, 1],
    )
    assert.deepEqual(view.phaseBasisCounts, { go: 2, python: 2, unspecified: 2 })
    assert.deepEqual(view.sourceCounts, { go: 2, python: 3, holdover: 0, unknown: 0, recomputed: 0 })
  })

  it('builds sorted projections, folded medians, and visible residual maxima', () => {
    const observations = [
      {
        id: 'phase-20-high',
        icao: 'A',
        beam_center_us: 120,
        bearing_deg: 20,
        residual_deg: 8,
        residual_corrected_deg: 6,
        range_nm: 30,
        classification: 'inlier',
        sync: true,
      },
      {
        id: 'phase-negative',
        icao: 'A',
        beam_center_us: 110,
        bearing_deg: -5,
        residual_deg: -4,
        range_nm: 10,
        classification: 'soft',
        sync: true,
      },
      {
        id: 'phase-20-low',
        icao: 'A',
        beam_center_us: 115,
        bearing_deg: 20,
        residual_deg: 2,
        range_nm: 20,
        classification: 'inlier',
        sync: true,
      },
      {
        id: 'missing-phase',
        icao: 'A',
        beam_center_us: 130,
        residual_deg: 90,
        sync: true,
      },
    ]
    const df11Dots = [
      { icao: 'A', arrival_beast_us: 125, residual_deg: -12, timing_class: 'late' },
    ]

    const view = buildResidualChartViewModel({
      observations,
      df11Dots,
      windowStartUs: 100,
      windowEndUs: 200,
      classifyObservation,
    })

    assert.deepEqual(view.phaseResidualRows.map(row => row.phaseDeg), [-5, 20, 20])
    assert.deepEqual(view.rangeResidualRows.map(row => row.rangeNm), [10, 20, 30])
    assert.ok(view.rangeResidualRows.every(row => view.visibleObservations.includes(row.observation)), 'each row keeps its burst, for its radar colour')
    assert.deepEqual(view.foldedPhaseCurve, [
      { phaseCenterDeg: 22.5, residualDeg: 5 },
      { phaseCenterDeg: 352.5, residualDeg: -4 },
    ])
    assert.equal(view.maxAbsResidualBursts, 90)
    assert.equal(view.maxAbsResidualDf11, 12)
  })
})

describe('downsampleScatterByPixel', () => {
  it('retains pixel extrema and endpoints in stable input order', () => {
    const points = [
      { id: 'global-first', x: 0.1, y: 5, series: 'common' },
      { id: 'minimum', x: 0.2, y: -10, series: 'common' },
      { id: 'middle', x: 0.3, y: 2, series: 'common' },
      { id: 'maximum', x: 0.4, y: 20, series: 'common' },
      { id: 'bucket-last', x: 0.8, y: 3, series: 'common' },
      { id: 'global-latest', x: 1.2, y: 4, series: 'common' },
    ]

    const sampled = downsampleScatterByPixel(points, {
      x: point => point.x,
      y: point => point.y,
      series: point => point.series,
      width: 10,
    })

    assert.deepEqual(
      sampled.map(point => point.id),
      ['global-first', 'minimum', 'maximum', 'bucket-last', 'global-latest'],
    )
    assert.ok(sampled.length <= points.length)
  })

  it('retains a rare series even when it shares a pixel with a common series', () => {
    const points = [
      { id: 'common-first', x: 2.1, y: 1, series: 'common' },
      { id: 'rare', x: 2.2, y: 1, series: 'rare' },
      { id: 'common-last', x: 2.3, y: 1, series: 'common' },
    ]

    const sampled = downsampleScatterByPixel(points, {
      x: point => point.x,
      y: point => point.y,
      series: point => point.series,
      width: 4,
    })

    assert.deepEqual(sampled, points)
  })

  it('excludes invalid coordinates and deduplicates multi-role selections', () => {
    const repeated = { id: 'only-valid', x: 1, y: 2, series: 'a' }
    const points = [
      { id: 'invalid-x', x: NaN, y: 1, series: 'a' },
      repeated,
      repeated,
      { id: 'invalid-y', x: 2, y: Infinity, series: 'a' },
    ]

    const sampled = downsampleScatterByPixel(points, {
      x: point => point.x,
      y: point => point.y,
      series: point => point.series,
      width: 3,
    })

    assert.deepEqual(sampled, [repeated])
    assert.ok(sampled.length <= points.length)
  })
})

describe('residualTimeTicks', () => {
  it('steps back from the latest point in whole, readable steps', () => {
    assert.deepEqual(residualTimeTicks(280).map(tick => tick.label), ['latest', '−60 s', '−2 min', '−3 min', '−4 min'])
    assert.deepEqual(residualTimeTicks(40).map(tick => tick.agoS), [0, 10, 20, 30, 40])
    assert.deepEqual(residualTimeTicks(0).map(tick => tick.label), ['latest'])
  })
})
