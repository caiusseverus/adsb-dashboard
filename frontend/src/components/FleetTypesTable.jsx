import { Fragment, useEffect, useState } from 'react'
import { useFleetData } from '../hooks/useFleetData'
import { formatAgo, fmtAlt, fmtDateTime } from '../utils/format'
import { formatOperator } from '../utils/formatOperator'
import { wakeName } from '../utils/typeCategory'
import Pager, { PAGE_SIZE } from './Pager'
import { RequestState } from './RequestState'
import { useUrlValues } from '../hooks/useUrlState'
import s from './FleetTypesTable.module.css'

function fmtNum(n) {
  if (n == null) return '—'
  return Number(n).toLocaleString()
}

function WtcBadge({ wtc }) {
  if (!wtc) return null
  const cls = { L: s.wtcL, M: s.wtcM, H: s.wtcH, J: s.wtcJ }[wtc] || ''
  return <span title={'Wake category: ' + wakeName(wtc)} className={s.wtcBadge + ' ' + cls}>{wtc}</span>
}

const EXPLORER = { sortCol: 'airframes', sortDir: 'desc', milFilter: 'all', search: '', groupByMfr: false, page: 0 }
const EXPLORER_CHOICES = { sortCol: ['type_code', 'airframes', 'flights', 'last_seen'], sortDir: ['asc', 'desc'], milFilter: ['all', 'military', 'civil'] }
const TEXT_COLUMNS = new Set(['type_code'])
const EXPLORER_NAMES = { sortCol: 'sort', sortDir: 'order', milFilter: 'types', groupByMfr: 'by-maker' }

function useTableData(endpoint, page, since, milFilter, fields) {
  return useFleetData(endpoint, since, {
    limit: PAGE_SIZE, offset: page * PAGE_SIZE, ...fields,
    ...(milFilter !== 'all' && { military: milFilter === 'civil' ? 0 : 1 }),
  }, 180)   // coalesces keystrokes
}

function AirframeRows({ row, since, milFilter, onSelectIcao, groupByMfr, explore }) {
  const [page, setPage] = useState(0)
  const [expandedIcao, setExpandedIcao] = useState(null)
  const result = useTableData('type_airframes', page, since, milFilter, { type_codes: row.type_codes })
  const { data } = result
  const filters = { type_code: row.type_codes }
  if (milFilter !== 'all') filters.military = milFilter === 'military' ? 1 : 0
  return (
    <div className={s.subTableWrap}>
      <div className={s.header}>
        <span>{fmtNum(row.airframes)} aircraft · {row.type_name || row.group_key} {!groupByMfr && <WtcBadge wtc={row.wtc} />}</span>
        {!groupByMfr && <button onClick={() => explore(filters)}>View in Sightings</button>}
      </div>
      <RequestState resource={result} name="aircraft" />
      {!data ? null : !data.length ? <p className={s.empty}>No aircraft match.</p> : (
        <table className={s.subTable}>
          <thead><tr>
            <th>Aircraft</th>
            <th className={s.secondary}>Operator</th>
            <th className={s.secondary}>Country</th>
            <th>Visits</th>
            <th>Last seen</th>
            <th>Details</th>
          </tr></thead>
          <tbody>
            {data.map(af => (
              <Fragment key={af.icao}>
                <tr>
                  <td>
                    <button className={s.icao} onClick={() => onSelectIcao(af.icao)}>
                      {af.registration || af.icao}
                    </button>
                    {!!af.military && <span className={s.milBadge}>MIL</span>}
                    <small>{[groupByMfr && af.type_code, af.registration && af.icao].filter(Boolean).join(' · ')}</small>
                  </td>
                  <td className={s.secondary}>{formatOperator(af.operator_display || af.operator) || '—'}</td>
                  <td className={s.secondary}>{af.country || '—'}</td>
                  <td className={s.num}>{fmtNum(af.visit_count)}</td>
                  <td title={fmtDateTime(af.last_seen)}>{formatAgo(af.last_seen)}</td>
                  <td>
                    <button className={s.more} aria-expanded={expandedIcao === af.icao}
                      aria-label={'More about ' + af.icao}
                      onClick={() => setExpandedIcao(expandedIcao === af.icao ? null : af.icao)}>
                      {expandedIcao === af.icao ? '▾' : '▸'}
                    </button>
                  </td>
                </tr>
                {expandedIcao === af.icao && (
                  <tr>
                    <td colSpan={6}>
                      <div className={s.facts}>
                        <div>{[formatOperator(af.operator_display || af.operator), af.country, af.year].filter(Boolean).join(' · ')}</div>
                        <div>Seen {af.sighting_count === 1 ? 'once' : fmtNum(af.sighting_count) + ' times'}</div>
                        <div>{fmtNum(af.total_messages)} messages</div>
                        <div>Highest altitude {fmtAlt(af.max_altitude)}</div>
                        {af.top_routes?.length > 0 && <div>Top routes {af.top_routes.join(', ')}</div>}
                      </div>
                    </td>
                  </tr>
                )}
              </Fragment>
            ))}
          </tbody>
        </table>
      )}
      <Pager page={page} total={row.airframes} onPage={setPage} label="Aircraft" />
    </div>
  )
}

export default function FleetTypesTable({ since, onSelectIcao, explore }) {
  const [filters, setFilters] = useUrlValues(EXPLORER, EXPLORER_CHOICES, EXPLORER_NAMES)
  const { sortCol, sortDir, milFilter, search, groupByMfr, page } = filters
  const setPage = next => setFilters({ page: next })
  const [expandedRow, setExpandedRow] = useState(null)

  const fields = { sort_col: sortCol, sort_dir: sortDir }
  if (search) fields.search = search
  if (groupByMfr) fields.group_by = 'manufacturer'
  const result = useTableData('types_table', page, since, milFilter, fields)
  const { data } = result
  const total = data?.total ?? 0
  // Another period may have fewer pages.
  const lastPage = data ? Math.max(0, Math.ceil(total / PAGE_SIZE) - 1) : page
  useEffect(() => { if (page > lastPage) setFilters({ page: lastPage }) }, [page, lastPage, setFilters])

  function changeFilters(changes) {
    setFilters({ ...changes, page: 0 })
    setExpandedRow(null)
  }

  function toggleSort(col) {
    changeFilters({ sortCol: col, sortDir: sortCol === col ? (sortDir === 'desc' ? 'asc' : 'desc') : TEXT_COLUMNS.has(col) ? 'asc' : 'desc' })
  }

  function sortHeader(col, name, className) {
    const active = sortCol === col
    const direction = sortDir === 'asc' ? 'ascending' : 'descending'
    return (
      <th className={className} aria-sort={active ? direction : undefined}>
        <button className={s.sortable} onClick={() => toggleSort(col)}>
          {name}<span aria-hidden="true">{!active ? ' ⇅' : sortDir === 'desc' ? ' ↓' : ' ↑'}</span>
        </button>
      </th>
    )
  }

  return (
    <section className={s.container}>
      <div className={s.header}>
        <h3 className={s.heading}>
          {groupByMfr ? 'Manufacturers' : 'Aircraft types'}
          {data && <span className={s.count}>{fmtNum(total)}</span>}
        </h3>
        <div className={s.controls}>
          <input className={s.searchInput} type="search" maxLength={50} aria-label="Search type or manufacturer"
            placeholder="Type or manufacturer" value={search} onChange={e => changeFilters({ search: e.target.value })} />
          {['all', 'civil', 'military'].map(f => (
            <button key={f} aria-pressed={milFilter === f} onClick={() => changeFilters({ milFilter: f })}>
              {f.charAt(0).toUpperCase() + f.slice(1)}
            </button>
          ))}
          <button aria-pressed={groupByMfr} onClick={() => changeFilters({ groupByMfr: !groupByMfr })}>
            Group by manufacturer
          </button>
        </div>
      </div>
      <RequestState resource={result} name="types" />
      <table className={s.table}>
        <thead>
          <tr>
            {sortHeader('type_code', groupByMfr ? 'Manufacturer' : 'Type')}
            <th className={s.secondary}>{groupByMfr ? 'Types' : 'Type name'}</th>
            {!groupByMfr && <th className={s.secondary}>Wake</th>}
            {sortHeader('airframes', 'Aircraft')}
            {sortHeader('flights', 'Visits')}
            {sortHeader('last_seen', 'Last seen')}
          </tr>
        </thead>
        <tbody>
          {!data ? null : !data.items.length ? (
            <tr><td colSpan={groupByMfr ? 5 : 6} className={s.empty}>No types match.</td></tr>
          ) : data.items.map(row => {
            const key = row.group_key
            const isExpanded = expandedRow === key
            return (
              <Fragment key={key}>
                <tr className={s.typeRow} onClick={() => setExpandedRow(isExpanded ? null : key)}>
                  <td>
                    <button className={s.typeCode} aria-expanded={isExpanded}>
                      <span aria-hidden="true">{isExpanded ? '▾ ' : '▸ '}</span>{key}
                    </button>
                  </td>
                  <td className={s.secondary}>
                    {groupByMfr ? row.type_codes.split(',').join(', ') : row.type_name || '—'}
                  </td>
                  {!groupByMfr && <td className={s.secondary}><WtcBadge wtc={row.wtc} /></td>}
                  <td className={s.num}>{fmtNum(row.airframes)}</td>
                  <td className={s.num}>{fmtNum(row.flights)}</td>
                  <td title={fmtDateTime(row.last_seen)}>{formatAgo(row.last_seen)}</td>
                </tr>
                {isExpanded && (
                  <tr className={s.expandedRow}>
                    <td colSpan={groupByMfr ? 5 : 6}>
                      <AirframeRows row={row} since={since} milFilter={milFilter}
                        onSelectIcao={onSelectIcao} groupByMfr={groupByMfr} explore={explore} />
                    </td>
                  </tr>
                )}
              </Fragment>
            )
          })}
        </tbody>
      </table>
      <Pager page={page} total={total} onPage={setPage} label="Aircraft types" />
    </section>
  )
}
