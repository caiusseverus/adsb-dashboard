import { Fragment, useId, useState } from 'react'
import { sortRows } from '../utils/sortRows'
import Pager, { PAGE_SIZE } from './Pager'
import styles from './DataTable.module.css'

/**
 * columns: { key, label, num, value(row), cell(row) }. A column with a value can be sorted, and
 * shows the value unless it has a cell. Where the table is narrow, each row becomes a card with
 * the labels inside it. `sort` is a key, with "-" before it for largest first.
 * With `detail`, the first cell of each row opens what it returns under the row.
 */
export default function DataTable({ label, columns, rows, rowKey, sort: initial = '', detail, open, onOpen }) {
  const [sort, setSort] = useState(initial)
  const [page, setPage] = useState(0)
  const id = useId()
  const descending = sort.startsWith('-')
  const key = descending ? sort.slice(1) : sort
  const by = columns.find(column => column.key === key)
  const sorted = by ? sortRows(rows, by.value, descending) : rows
  const at = Math.min(page, Math.max(0, Math.ceil(rows.length / PAGE_SIZE) - 1))
  const choose = next => { setSort(next); setPage(0) }
  const sortable = rows.length > 1 && columns.some(column => column.value)

  // The roles are written out because a table drawn as cards loses them.
  return (
    <div className={styles.wrap}>
      {sortable && rows.length > 5 && (
        <div className={styles.narrowSort}>
          <label>Sort by{' '}
            <select value={key} onChange={event => choose(event.target.value)}>
              {!by && <option value={key}>As listed</option>}
              {columns.filter(column => column.value).map(column => <option key={column.key} value={column.key}>{column.label}</option>)}
            </select>
          </label>
          <button type="button" disabled={!by} onClick={() => choose(descending ? key : `-${key}`)}>{descending ? 'Descending' : 'Ascending'}</button>
        </div>
      )}
      <table className={styles.table} aria-label={label} role="table">
        <thead role="rowgroup">
          <tr role="row">
            {columns.map(column => {
              const active = column.key === key
              return (
                <th key={column.key} role="columnheader" scope="col" title={column.title} className={column.num ? styles.num : undefined}
                  aria-sort={active && by ? (descending ? 'descending' : 'ascending') : undefined}>
                  {sortable && column.value
                    ? <button type="button" onClick={() => choose(active && !descending ? `-${key}` : column.key)}>
                      {column.label}<span aria-hidden="true">{active ? (descending ? ' ↓' : ' ↑') : ''}</span>
                    </button>
                    : column.label}
                </th>
              )
            })}
          </tr>
        </thead>
        <tbody role="rowgroup">
          {sorted.slice(at * PAGE_SIZE, (at + 1) * PAGE_SIZE).map(row => {
            const name = rowKey(row)
            const isOpen = detail && open === name
            const toggle = () => onOpen(isOpen ? null : name)
            return (
              <Fragment key={name}>
                <tr role="row" data-open={isOpen || undefined} className={detail && styles.opens}
                  onClick={detail && (event => { if (!event.target.closest('button, a')) toggle() })}>
                  {columns.map((column, index) => {
                    const content = column.cell ? column.cell(row) : column.value(row) ?? '—'
                    return (
                      <td key={column.key} role="cell" className={column.num ? styles.num : undefined} data-label={index ? column.label : undefined}>
                        {detail && !index
                          ? <button type="button" className={styles.opener} aria-expanded={isOpen} aria-controls={isOpen ? id : undefined} onClick={toggle}>
                            <span aria-hidden="true">{isOpen ? '▾' : '▸'}</span> {content}
                          </button>
                          : content}
                      </td>
                    )
                  })}
                </tr>
                {isOpen && <tr role="row" id={id} className={styles.detail}><td role="cell" colSpan={columns.length}>{detail(row)}</td></tr>}
              </Fragment>
            )
          })}
        </tbody>
      </table>
      <Pager page={at} total={rows.length} onPage={setPage} label={label} />
    </div>
  )
}
