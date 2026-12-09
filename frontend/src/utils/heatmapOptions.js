const OPTIONS_TTL_MS = 60 * 60 * 1000

let optionsRequest
let expiresAt

export function loadHeatmapOptions() {
  if (optionsRequest && Date.now() < expiresAt) return optionsRequest

  expiresAt = Infinity
  optionsRequest = fetch('/api/history/heatmap/options')
    .then(response => {
      if (!response.ok) throw new Error(`HTTP ${response.status}`)
      return response.json()
    })
    .then(({ types, operators }) => {
      const options = { types: [...types].sort(), operators: [...operators].sort() }
      expiresAt = Date.now() + OPTIONS_TTL_MS
      return options
    })
    .catch(error => {
      optionsRequest = undefined
      throw error
    })
  return optionsRequest
}
