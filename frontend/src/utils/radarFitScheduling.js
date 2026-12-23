export function describeFitScheduling(setting, search) {
  if (setting?.configurable !== true) return 'Radar is off.'
  const wanted = setting.enabled === true
  return search?.fit_as_soon_as_eligible === wanted ? '' : `${wanted ? 'On' : 'Off'}, not yet applied.`
}


export async function confirmSavedFitScheduling(requested, reload, current) {
  if (!await reload()) return false
  const saved = current()?.fitScheduling
  return saved?.configurable === true && saved.enabled === requested
}
