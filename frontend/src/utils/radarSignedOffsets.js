// The detail API already projects every offset against the same current reference.
export function radarSignedOffsets(detail) {
  if (detail?.relative_to !== 'pin' || !detail.pin) return null
  const recent = Array.isArray(detail.recent) ? detail.recent : []
  return ['east', 'north'].map(axis => {
    const key = `${axis}_km`
    const points = recent
      .filter(fit => Number.isFinite(fit?.ts) && fit.ts > 0 && fit.ts <= 8.64e12 && Number.isFinite(fit[key]))
      .map(fit => ({ ts: fit.ts, value: fit[key] }))
      .sort((a, b) => a.ts - b.ts)
    const references = [
      { label: 'Current rolling fitted place', value: detail.place_offset?.[key], colour: '#f0883e', dash: '6 3' },
      { label: 'Current A09 centre', value: detail.stationary?.center_offset?.[key], colour: '#39c5bb', dash: '2 3' },
    ].filter(line => Number.isFinite(line.value))
    return { axis, points, references }
  })
}
