function mergeChartEvents(existing, incoming, timeKey, windowS, maxPoints) {
  if (!incoming?.length) return existing ?? []
  const merged = new Map()
  for (const event of [...(existing ?? []), ...(incoming ?? [])]) {
    const eventUs = Number(event?.[timeKey] ?? 0)
    if (!Number.isFinite(eventUs) || eventUs <= 0) continue
    const key = String(
      event?.event_id
      ?? `${event?.event_kind ?? timeKey}:${event?.event_seq ?? 0}:${event?.icao ?? 'unknown'}:${eventUs}`,
    )
    merged.set(key, event)
  }
  const ordered = [...merged.values()].sort(
    (left, right) => Number(left?.[timeKey] ?? 0) - Number(right?.[timeKey] ?? 0),
  )
  const latestUs = Number(ordered.at(-1)?.[timeKey] ?? 0)
  const cutoffUs = latestUs > 0 ? latestUs - Number(windowS) * 1_000_000 : 0
  const windowed = ordered.filter(event => Number(event?.[timeKey] ?? 0) >= cutoffUs)
  return windowed.length > maxPoints ? windowed.slice(-maxPoints) : windowed
}

export function mergeChartHistoryPayload(previous, incoming, windowS, maxBurstPoints, maxDf11Points) {
  const cursors = incoming?.chart_cursors ?? {}
  if (
    !previous
    || !cursors.delta
    || cursors.reset_required
    || previous.epoch !== incoming.epoch
    || previous.iid !== incoming.iid
  ) {
    return incoming
  }
  return {
    ...previous,
    ...incoming,
    alignment_observations: incoming.alignment_observations ? mergeChartEvents(
      previous.alignment_observations, incoming.alignment_observations, 'beam_center_us', windowS, 12_000,
    ) : undefined,
    recorded_observations: mergeChartEvents(
      previous.recorded_observations,
      incoming.recorded_observations,
      'beam_center_us',
      windowS,
      maxBurstPoints,
    ),
    recorded_df11_residual_observations: mergeChartEvents(
      previous.recorded_df11_residual_observations,
      incoming.recorded_df11_residual_observations,
      'arrival_beast_us',
      windowS,
      maxDf11Points,
    ),
  }
}
