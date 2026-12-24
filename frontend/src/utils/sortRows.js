const missing = value => value == null || value === '' || Number.isNaN(value)

/** Rows in the order of value(row). Those without a value stay last either way. */
export function sortRows(rows, value, descending = false) {
  const turn = descending ? -1 : 1
  return rows.map(row => [value(row), row]).sort(([a], [b]) => {
    if (missing(a) || missing(b)) return missing(a) - missing(b)
    return turn * (typeof a === 'string' ? a.localeCompare(b, undefined, { numeric: true }) : a - b)
  }).map(([, row]) => row)
}
