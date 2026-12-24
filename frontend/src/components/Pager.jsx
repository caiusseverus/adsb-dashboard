import styles from './DataTable.module.css'

export const PAGE_SIZE = 50

/** page counts from 0. Draws nothing when everything fits on one. */
export default function Pager({ page, total, onPage, size = PAGE_SIZE, label }) {
  if (total <= size) return null
  const first = page * size
  return (
    <nav className={styles.pager} aria-label={`${label}: pages`}>
      <span>{(first + 1).toLocaleString()}–{Math.min(first + size, total).toLocaleString()} of {total.toLocaleString()}</span>
      <button type="button" disabled={!page} onClick={() => onPage(page - 1)}>Previous</button>
      <button type="button" disabled={first + size >= total} onClick={() => onPage(page + 1)}>Next</button>
    </nav>
  )
}
