const FOLDED_PHASE_BIN_COUNT = 24

function isWithinWindow(value, startUs, endUs) {
  return Number.isFinite(value) && value >= startUs && value <= endUs
}

function countClassification(observation, counts) {
  if (observation?.classification === 'inlier') counts.inlier += 1
  else if (observation?.classification === 'soft') counts.soft += 1
  else if (observation?.classification === 'rejected') counts.rejected += 1
}

function countPhaseBasis(row, counts) {
  const phaseBasis = row?.phase_basis || 'unspecified'
  counts[phaseBasis] = (counts[phaseBasis] || 0) + 1
}

function countObservationSource(observation, counts) {
  const sourcePath = observation?.source_path || ''
  if (observation?.recomputed) counts.recomputed += 1
  else if (sourcePath.startsWith('recorded_go_')) counts.go += 1
  else if (
    sourcePath.startsWith('recorded_python_')
    || sourcePath.startsWith('recorded_burst_alignment')
  ) {
    counts.python += 1
  } else if (sourcePath !== 'recorded_df11_timing') {
    counts.unknown += 1
  }
}

function countDf11Source(dot, counts) {
  const residualSource = dot?.residual_source || ''
  if (dot?.recomputed) counts.recomputed += 1
  else if (residualSource.startsWith('go_')) counts.go += 1
  else if (residualSource) counts.python += 1
}

function buildFoldedPhaseCurve(rows) {
  const bins = Array.from({ length: FOLDED_PHASE_BIN_COUNT }, (_, index) => ({
    phaseCenterDeg: (index + 0.5) * (360 / FOLDED_PHASE_BIN_COUNT),
    values: [],
  }))

  for (const row of rows) {
    const phaseDeg = ((row.phaseDeg % 360) + 360) % 360
    const index = Math.min(
      bins.length - 1,
      Math.floor((phaseDeg / 360) * bins.length),
    )
    bins[index].values.push(row.residualDeg)
  }

  return bins
    .filter(bin => bin.values.length > 0)
    .map(bin => {
      const sorted = bin.values.slice().sort((a, b) => a - b)
      const middle = Math.floor(sorted.length / 2)
      const residualDeg = sorted.length % 2 === 1
        ? sorted[middle]
        : (sorted[middle - 1] + sorted[middle]) / 2
      return { phaseCenterDeg: bin.phaseCenterDeg, residualDeg }
    })
}

export function buildResidualChartViewModel({
  observations = [],
  df11Dots = [],
  windowStartUs,
  windowEndUs,
  selectedIcao = null,
  syncDrivingOnly = false,
  classifyObservation,
}) {
  const startUs = Number(windowStartUs)
  const endUs = Number(windowEndUs)
  const classify = typeof classifyObservation === 'function'
    ? classifyObservation
    : () => ({ classifierInput: false })

  const allObservations = []
  const visibleObservations = []
  const visibleCounts = { inlier: 0, soft: 0, rejected: 0, sync: 0, nonSync: 0 }
  const fullCounts = { inlier: 0, soft: 0, rejected: 0, sync: 0, nonSync: 0 }
  const phaseBasisCounts = {}
  const sourceCounts = { go: 0, python: 0, holdover: 0, unknown: 0, recomputed: 0 }

  for (const observation of observations ?? []) {
    const sampleUs = Number(observation?.beam_center_us ?? 0)
    if (!isWithinWindow(sampleUs, startUs, endUs)) continue
    if (selectedIcao && observation?.icao !== selectedIcao) continue

    const classifierInput = Boolean(classify(observation)?.classifierInput)
    allObservations.push(observation)
    countClassification(observation, fullCounts)
    if (classifierInput) fullCounts.sync += 1
    else fullCounts.nonSync += 1
    countPhaseBasis(observation, phaseBasisCounts)
    countObservationSource(observation, sourceCounts)

    if (syncDrivingOnly && !classifierInput) continue
    visibleObservations.push(observation)
    countClassification(observation, visibleCounts)
    if (classifierInput) visibleCounts.sync += 1
    else visibleCounts.nonSync += 1
  }

  const allDf11Dots = []
  const fullDfCounts = { early: 0, onTime: 0, late: 0 }
  for (const dot of df11Dots ?? []) {
    const sampleUs = Number(dot?.arrival_beast_us ?? 0)
    if (!isWithinWindow(sampleUs, startUs, endUs)) continue
    if (selectedIcao && dot?.icao !== selectedIcao) continue

    allDf11Dots.push(dot)
    if (dot?.timing_class === 'early') fullDfCounts.early += 1
    else if (dot?.timing_class === 'on_time') fullDfCounts.onTime += 1
    else if (dot?.timing_class === 'late') fullDfCounts.late += 1
    countPhaseBasis(dot, phaseBasisCounts)
    countDf11Source(dot, sourceCounts)
  }

  const visibleDf11Dots = syncDrivingOnly ? [] : allDf11Dots
  const phaseResidualRows = visibleObservations
    .map(observation => ({
      key: `${observation?.icao ?? 'unknown'}-${Number(observation?.beam_center_us ?? observation?.raw_arrival_us ?? 0)}-${Number(observation?.residual_deg ?? 0).toFixed(3)}`,
      phaseDeg: Number(observation?.bearing_deg),
      residualDeg: Number(observation?.residual_deg),
      residualCorrectedDeg: Number(observation?.residual_corrected_deg ?? observation?.residual_deg),
      classification: observation?.classification,
      icao: observation?.icao,
      bearingDeg: Number(observation?.bearing_deg),
      rangeNm: Number(observation?.range_nm),
      observation,
    }))
    .filter(row => Number.isFinite(row.phaseDeg) && Number.isFinite(row.residualDeg))
    .sort((a, b) => (a.phaseDeg - b.phaseDeg) || a.key.localeCompare(b.key))
  const rangeResidualRows = phaseResidualRows
    .filter(row => Number.isFinite(row.rangeNm) && Number.isFinite(row.residualCorrectedDeg))
    .sort((a, b) => (a.rangeNm - b.rangeNm) || a.key.localeCompare(b.key))

  const maxAbsResidualBursts = visibleObservations.reduce((maximum, observation) => {
    const value = Math.abs(Number(observation?.residual_deg))
    return Number.isFinite(value) ? Math.max(maximum, value) : maximum
  }, 0)
  const maxAbsResidualDf11 = visibleDf11Dots.reduce((maximum, dot) => {
    const value = Math.abs(Number(dot?.residual_deg ?? 0))
    return Number.isFinite(value) ? Math.max(maximum, value) : maximum
  }, 0)

  return {
    allObservations,
    allDf11Dots,
    visibleObservations,
    visibleDf11Dots,
    inlierCount: visibleCounts.inlier,
    softCount: visibleCounts.soft,
    rejectedCount: visibleCounts.rejected,
    syncDrivingCount: visibleCounts.sync,
    nonSyncDrivingCount: visibleCounts.nonSync,
    fullInlierCount: fullCounts.inlier,
    fullSoftCount: fullCounts.soft,
    fullRejectedCount: fullCounts.rejected,
    fullSyncFitCount: fullCounts.sync,
    fullNonSyncBurstCount: fullCounts.nonSync,
    fullDfEarlyCount: fullDfCounts.early,
    fullDfOnTimeCount: fullDfCounts.onTime,
    fullDfLateCount: fullDfCounts.late,
    phaseBasisCounts,
    sourceCounts,
    phaseResidualRows,
    rangeResidualRows,
    foldedPhaseCurve: buildFoldedPhaseCurve(phaseResidualRows),
    maxAbsResidualBursts,
    maxAbsResidualDf11,
  }
}

export function downsampleScatterByPixel(points, {
  x,
  y,
  series,
  width,
}) {
  const source = points ?? []
  if (!source.length) return []

  const xValue = typeof x === 'function' ? x : () => NaN
  const yValue = typeof y === 'function' ? y : () => NaN
  const seriesValue = typeof series === 'function' ? series : () => ''
  const pixelWidth = Math.max(1, Math.floor(Number(width) || 1))
  const valid = []
  const bucketsBySeries = new Map()

  for (let index = 0; index < source.length; index += 1) {
    const point = source[index]
    const pointX = Number(xValue(point))
    const pointY = Number(yValue(point))
    if (!Number.isFinite(pointX) || !Number.isFinite(pointY)) continue

    const pixelColumn = Math.max(0, Math.min(pixelWidth - 1, Math.floor(pointX)))
    const seriesKey = seriesValue(point)
    let seriesBuckets = bucketsBySeries.get(seriesKey)
    if (!seriesBuckets) {
      seriesBuckets = new Map()
      bucketsBySeries.set(seriesKey, seriesBuckets)
    }
    let bucket = seriesBuckets.get(pixelColumn)
    if (!bucket) {
      bucket = {
        first: index,
        last: index,
        minY: index,
        minYValue: pointY,
        maxY: index,
        maxYValue: pointY,
      }
      seriesBuckets.set(pixelColumn, bucket)
    } else {
      bucket.last = index
      if (pointY < bucket.minYValue) {
        bucket.minY = index
        bucket.minYValue = pointY
      }
      if (pointY > bucket.maxYValue) {
        bucket.maxY = index
        bucket.maxYValue = pointY
      }
    }
    valid.push(index)
  }

  if (!valid.length) return []

  const retained = new Set([valid[0], valid[valid.length - 1]])
  for (const seriesBuckets of bucketsBySeries.values()) {
    for (const bucket of seriesBuckets.values()) {
      retained.add(bucket.first)
      retained.add(bucket.last)
      retained.add(bucket.minY)
      retained.add(bucket.maxY)
    }
  }

  const seenPoints = new Set()
  const sampled = []
  for (const index of [...retained].sort((left, right) => left - right)) {
    const point = source[index]
    if (seenPoints.has(point)) continue
    seenPoints.add(point)
    sampled.push(point)
  }
  return sampled
}

// Ticks for a time axis that ends at the latest point: whole steps back from it, at most about six.
export function residualTimeTicks(spanS) {
  const span = Number.isFinite(spanS) && spanS > 0 ? spanS : 0
  const stepS = [5, 10, 15, 30, 60, 120, 300, 600].find(step => span / step <= 6) ?? 1200
  const ticks = []
  for (let agoS = 0; agoS <= span + 1e-6; agoS += stepS) {
    ticks.push({ agoS, label: agoS === 0 ? 'latest' : agoS < 120 ? `−${agoS} s` : `−${agoS / 60} min` })
  }
  return ticks
}
