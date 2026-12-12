// Keep thousands of heatmap cells out of the tab order. Arrow keys move
// within a row or column, skipping buckets with no observations.
export function navigateHeatmap(event, columns, columnMajor = false) {
  const offsets = columnMajor
    ? { ArrowLeft: -7, ArrowRight: 7, ArrowUp: -1, ArrowDown: 1 }
    : { ArrowLeft: -1, ArrowRight: 1, ArrowUp: -columns, ArrowDown: columns }
  const step = offsets[event.key]
  if (!step) return
  event.preventDefault()
  const cells = event.currentTarget.querySelectorAll('button')
  const start = Array.prototype.indexOf.call(cells, event.target)
  if (start < 0) return
  const size = columnMajor ? 7 : columns
  for (let i = start + step; i >= 0 && i < cells.length; i += step) {
    if (Math.abs(step) === 1 && Math.floor(i / size) !== Math.floor(start / size)) break
    if (cells[i].disabled) continue
    cells[i].focus()
    break
  }
}
