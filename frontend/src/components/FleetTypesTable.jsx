import { Fragment, useState, useEffect } from 'react'
import { useReloadableFetch } from '../utils/useFetch'
import { useFleetFilters } from '../hooks/useFleetFilters'
import s from './FleetTypesTable.module.css'

const PAGE_SIZE = 15

function fmtAge(ts) {
  if (!ts) return '—'
  const diff = Math.floor(Date.now() / 1000) - ts
  if (diff < 60) return `${diff}s ago`
  if (diff < 3600) return `${Math.floor(diff / 60)}m ago`
  if (diff < 86400) return `${Math.floor(diff / 3600)}h ago`
  return `${Math.floor(diff / 86400)}d ago`
}

function fmtNum(n) {
  if (n == null) return '—'
  return Number(n).toLocaleString()
}

function WtcBadge({ wtc }) {
  if (!wtc) return null
  const cls = { L: s.wtcL, M: s.wtcM, H: s.wtcH, J: s.wtcJ }[wtc] || ''
  const category = { L: 'Light', M: 'Medium', H: 'Heavy', J: 'Super' }[wtc]
  return <span title={'Wake turbulence category · ' + (category || wtc)} className={s.wtcBadge + ' ' + cls}>{wtc}</span>
}

function Pagination({ page, total, onPage, label }) {
  const last = Math.max(0, Math.ceil(total / PAGE_SIZE) - 1)
  if (last === 0) return null
  return (
    <nav className={s.pagination} aria-label={label}>
      <button aria-label="First page" disabled={page === 0} onClick={() => onPage(0)}>«</button>
      <button aria-label="Previous page" disabled={page === 0} onClick={() => onPage(page - 1)}>‹</button>
      <span aria-live="polite">
        {fmtNum(page * PAGE_SIZE + 1)}–{fmtNum(Math.min((page + 1) * PAGE_SIZE, total))} of {fmtNum(total)}
      </span>
      <button aria-label="Next page" disabled={page >= last} onClick={() => onPage(page + 1)}>›</button>
      <button aria-label="Last page" disabled={page >= last} onClick={() => onPage(last)}>»</button>
    </nav>
  )
}

function useTableData(endpoint, page, since, milFilter, fields) {
  const params = new URLSearchParams({ limit: PAGE_SIZE, offset: page * PAGE_SIZE, ...fields })
  if (since) params.set('since', since)
  if (milFilter !== 'all') params.set('military', milFilter === 'civil' ? 0 : 1)
  return useReloadableFetch('/api/fleet/' + endpoint + '?' + params)
}

function TableStatus({ loading, data, reload, label }) {
  return (
    <div role="status" className={s.empty}>
      {loading ? 'Loading…' : data ? 'No matching ' + label + '.' : (
        <>Couldn’t load {label}. <button className={s.btn} onClick={reload}>Retry</button></>
      )}
    </div>
  )
}

function AirframeRows({ row, since, milFilter, onSelectIcao, groupByMfr, explore }) {
  const [page, setPage] = useState(0)
  const [expandedIcao, setExpandedIcao] = useState(null)
  const result = useTableData('type_airframes', page, since, milFilter, { type_codes: row.type_codes })
  const { data, loading } = result
  const filters = { type_code: row.type_codes }
  if (milFilter !== 'all') filters.military = milFilter === 'military' ? 1 : 0
  return (
    <div className={s.subTableWrap}>
      <div className={s.header}>
        <span>{fmtNum(row.airframes)} airframes · {row.type_name || row.group_key} {!groupByMfr && <WtcBadge wtc={row.wtc} />}</span>
        {!groupByMfr && <button className={s.btn} onClick={() => explore(filters)}>View in Sightings</button>}
      </div>
      {loading || !data?.length ? <TableStatus {...result} label="airframes" /> : (
        <table className={s.subTable}>
          <thead><tr>
            <th>Aircraft</th>
            <th className={s.secondary}>Operator / owner</th>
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
                  <td className={s.secondary}>{af.operator_display || af.operator || '—'}</td>
                  <td className={s.secondary}>{af.country || '—'}</td>
                  <td className={s.num}>{fmtNum(af.visit_count)}</td>
                  <td title={new Date(af.last_seen * 1000).toLocaleString()}>{fmtAge(af.last_seen)}</td>
                  <td>
                    <button className={s.more} aria-expanded={expandedIcao === af.icao}
                      aria-label={'More about ' + af.icao}
                      onClick={() => setExpandedIcao(expandedIcao === af.icao ? null : af.icao)}>
                      {expandedIcao === af.icao ? 'Less' : 'More'}
                    </button>
                  </td>
                </tr>
                {expandedIcao === af.icao && (
                  <tr>
                    <td colSpan={6}>
                      <div className={s.facts}>
                        <div>{[af.operator_display || af.operator, af.country, af.year].filter(Boolean).join(' · ')}</div>
                        <div>{fmtNum(af.sighting_count)} lifetime sessions</div>
                        <div>{fmtNum(af.total_messages)} messages</div>
                        <div>Peak altitude {af.max_altitude == null ? '—' : fmtNum(af.max_altitude) + ' ft'}</div>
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
      <Pagination page={page} total={row.airframes} onPage={setPage} label="Airframes" />
    </div>
  )
}

export default function FleetTypesTable({ since, onSelectIcao, explore }) {
  const [filters, setFilters] = useFleetFilters('explorer', {
    sortCol: 'airframes', sortDir: 'desc', milFilter: 'all', search: '', groupByMfr: false,
  })
  const { sortCol, sortDir, milFilter, search, groupByMfr } = filters
  const [page, setPage] = useState(0)
  const [expandedRow, setExpandedRow] = useState(null)
  const [searchInput, setSearchInput] = useState(search)

  useEffect(() => {
    if (search === searchInput) return
    const timer = setTimeout(() => {
      setFilters(prev => ({ ...prev, search: searchInput }))
      setPage(0)
      setExpandedRow(null)
    }, 300)
    return () => clearTimeout(timer)
  }, [searchInput, search, setFilters])

  const fields = { sort_col: sortCol, sort_dir: sortDir }
  if (search) fields.search = search
  if (groupByMfr) fields.group_by = 'manufacturer'
  const result = useTableData('types_table', page, since, milFilter, fields)
  const { data, loading } = result
  const total = data?.total ?? 0

  function changeFilters(changes) {
    setFilters({ ...filters, ...changes })
    setPage(0)
    setExpandedRow(null)
  }

  function toggleSort(col) {
    changeFilters({ sortCol: col, sortDir: sortCol === col && sortDir === 'desc' ? 'asc' : 'desc' })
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
          {!loading && data && <span className={s.count}>{fmtNum(total)}</span>}
        </h3>
        <div className={s.controls}>
          <input className={s.searchInput} type="search" maxLength={50} aria-label="Search type or manufacturer"
            placeholder="Type or manufacturer…" value={searchInput} onChange={e => setSearchInput(e.target.value)} />
          {['all', 'civil', 'military'].map(f => (
            <button key={f} className={s.btn} aria-pressed={milFilter === f} onClick={() => changeFilters({ milFilter: f })}>
              {f.charAt(0).toUpperCase() + f.slice(1)}
            </button>
          ))}
          <button className={s.btn} aria-pressed={groupByMfr} onClick={() => changeFilters({ groupByMfr: !groupByMfr })}>
            Group by manufacturer
          </button>
        </div>
      </div>
      <table className={s.table}>
        <thead>
          <tr>
            {sortHeader('type_code', groupByMfr ? 'Maker' : 'Type')}
            <th className={s.secondary}>{groupByMfr ? 'Types' : 'Type name'}</th>
            {!groupByMfr && <th className={s.secondary}><abbr title="Wake turbulence category">WTC</abbr></th>}
            {sortHeader('airframes', 'Airframes')}
            {sortHeader('flights', 'Visits')}
            {sortHeader('last_seen', 'Last seen')}
          </tr>
        </thead>
        <tbody>
          {loading || !data?.items.length ? (
            <tr><td colSpan={groupByMfr ? 5 : 6}><TableStatus {...result} label="types" /></td></tr>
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
                  <td title={new Date(row.last_seen * 1000).toLocaleString()}>{fmtAge(row.last_seen)}</td>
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
      <Pagination page={page} total={total} onPage={setPage} label="Aircraft types" />
    </section>
  )
}
