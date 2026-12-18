export function describeFitScheduling(setting, search) {
  if (setting?.configurable !== true) return 'Radar worker disabled.'
  const requested = setting.enabled === true
  const mode = search?.fit_as_soon_as_eligible
  if (typeof mode !== 'boolean') return `Saved: ${requested ? 'on' : 'off'}. Worker mode unconfirmed; no compatible report yet.`
  if (mode !== requested) return `Saved: ${requested ? 'on' : 'off'}. Worker last reported ${mode ? 'on' : 'off'}.`
  return mode ? 'Worker last reported fit as soon as eligible.' : 'Worker last reported normal fit pacing.'
}


export async function confirmSavedFitScheduling(requested, reload, current) {
  if (!await reload()) return false
  const saved = current()?.fitScheduling
  return saved?.configurable === true && saved.enabled === requested
}
