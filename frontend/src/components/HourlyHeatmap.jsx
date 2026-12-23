import { navigateHeatmap } from './heatmapNavigation'
import { useHistoryData } from './useHistoryData'
import { RequestState } from './RequestState'
import { useState, useRef, useMemo } from 'react'
import styles from './HourlyHeatmap.module.css'
import { TYPE_GROUPS } from '../utils/typeGroups'
import { cellColor } from '../utils/format'
import { loadHeatmapOptions } from '../utils/heatmapOptions'
import { useUrlState } from '../hooks/useUrlState'

const DAYS = 30
const GRID_HEIGHT = 480  // px — fixed regardless of bucket size

const METRICS = [
  { value: 'ac_total',    label: 'Total aircraft' },
  { value: 'ac_civil',    label: 'Civil' },
  { value: 'ac_military', label: 'Military' },
]
const BUCKETS = [
  { value: 15, label: '15 min' },
  { value: 60, label: '1 hr' },
]

const GROUPS = TYPE_GROUPS

function formatBucket(bucket, bucketMins) {
  const totalMins = bucket * bucketMins
  return `${String(Math.floor(totalMins / 60)).padStart(2, '0')}:${String(totalMins % 60).padStart(2, '0')}`
}

function buildDayList(today) {
  return Array.from({ length: DAYS }, (_, i) =>
    new Date(today - (DAYS - 1 - i) * 86400000).toISOString().slice(0, 10))
}

export default function HourlyHeatmap({ onSelectTime }) {
  const [metric, setMetric] = useUrlState('hourly', 'ac_total', METRICS.map(m => m.value))
  const [bucketMins, setBucketMins] = useUrlState('hourly-step', 15, BUCKETS.map(b => b.value))
  const [groupName, setGroup] = useUrlState('hourly-group', '')
  const group = GROUPS.find(g => g.value === groupName) ?? null
  const [typeCode, setTypeCode] = useUrlState('hourly-type', '')
  const [operator, setOperator] = useUrlState('hourly-operator', '')
  const [typeInput, setTypeInput] = useState(typeCode)
  const [opInput, setOpInput] = useState(operator)
  const [options, setOptions]       = useState({ types: [], operators: [] })
  const [tooltip, setTooltip]       = useState(null)
  const containerRef = useRef(null)
  const [focused, setFocused] = useState(null)

  function handleFilterFocus() {
    loadHeatmapOptions().then(setOptions).catch(() => {})
  }

  // Derive active filter mode
  const filterMode = typeCode ? 'type' : operator ? 'operator' : group ? 'group' : 'metric'

  // Fetch heatmap data whenever any param changes
  let url
  if (filterMode === 'type') {
    url = `/api/history/heatmap/type?type_code=${encodeURIComponent(typeCode)}&days=${DAYS}&bucket=${bucketMins}`
  } else if (filterMode === 'operator') {
    url = `/api/history/heatmap/operator?operator=${encodeURIComponent(operator)}&days=${DAYS}&bucket=${bucketMins}`
  } else if (filterMode === 'group') {
    const q = group.category
      ? `category=${encodeURIComponent(group.category)}`
      : `types=${encodeURIComponent(group.types.join(','))}`
    url = `/api/history/heatmap/group?${q}&days=${DAYS}&bucket=${bucketMins}`
  } else {
    url = `/api/history/heatmap?metric=${metric}&days=${DAYS}&bucket=${bucketMins}`
  }
  const chart = useHistoryData(url)
  const { data = [], today } = chart

  const allDays = useMemo(() => buildDayList(today), [today])
  const dayLabels = useMemo(() => allDays.map((d, i) => {
    const parsed = new Date(d + 'T00:00:00Z')
    if (i === 0 || parsed.getUTCDate() === 1) {
      return parsed.toLocaleDateString(undefined, { month: 'short', day: 'numeric', timeZone: 'UTC' })
    }
    if (i % 7 === 0) {
      return parsed.toLocaleDateString(undefined, { day: 'numeric', timeZone: 'UTC' })
    }
    return ''
  }), [allDays])

  const numBuckets = Math.round((24 * 60) / bucketMins)

  const byKey = {}
  data.forEach(row => { byKey[`${row.day}-${row.bucket}`] = row })
  const first = data.find(row => row.value != null)
  const tabKey = byKey[focused] ? focused : `${first?.day}-${first?.bucket}`
  const maxVal = Math.max(...data.map(d => d.value), 1)

  // Align each hour with its first bucket, including at 15-minute resolution.
  // Midnight (00:00) is at the bottom; 23:00 at the top.
  const hourLabels = Array.from({ length: 24 }, (_, h) => ({
    label: `${String(h).padStart(2, '0')}:00`,
    pct: ((24 - h - bucketMins / 120) / 24) * 100,
  }))

  function handleMouseEnter(e, day, bucket, value) {
    const rect = containerRef.current?.getBoundingClientRect()
    if (!rect) return
    setTooltip({ x: e.clientX - rect.left, y: e.clientY - rect.top, day, bucket, value })
  }

  function applyType(val) {
    const v = val.trim().toUpperCase()
    setTypeCode(v)
    setOperator('')
    setOpInput('')
    setGroup('')
  }

  function applyOperator(val) {
    const v = val.trim()
    setOperator(v)
    setTypeCode('')
    setTypeInput('')
    setGroup('')
  }

  function clearFilters() {
    setTypeCode(''); setTypeInput('')
    setOperator(''); setOpInput('')
    setGroup('')
  }

  return (
    <div className={styles.container} ref={containerRef}>
      <div className={styles.header}>
        <span className={styles.heading}>Mean aircraft · {DAYS} days · UTC{onSelectTime && ' · Select a time interval'}</span>
        <div className={styles.controls}>
          {/* Metric buttons — hidden when a filter is active */}
          {filterMode === 'metric' && METRICS.map(m => (
            <button
              key={m.value}
              className={metric === m.value ? styles.btnActive : styles.btn}
              onClick={() => setMetric(m.value)}
            >{m.label}</button>
          ))}

          {filterMode !== 'metric' && (
            <span className={styles.filterLabel}>
              {filterMode === 'type'     ? `Type: ${typeCode}`       :
               filterMode === 'operator' ? `Operator: ${operator}`   :
               `Group: ${group.label}`}
            </span>
          )}

          {/* Group preset dropdown — hidden when type/operator filter active */}
          {filterMode !== 'type' && filterMode !== 'operator' && (
            <select
              className={styles.select}
              value={group?.value ?? ''}
              onChange={e => {
                const val = e.target.value
                setGroup(val)
              }}
            >
              <option value="">— Type group —</option>
              {GROUPS.map(g => <option key={g.value} value={g.value}>{g.label}</option>)}
            </select>
          )}

          <div className={styles.sep} />

          {/* Type autocomplete */}
          <div className={styles.searchGroup}>
            <input
              id="hm-type-input"
              className={styles.searchInput}
              list="hm-type-list"
              placeholder="Filter by type…"
              value={typeInput}
              onFocus={handleFilterFocus}
              onChange={e => setTypeInput(e.target.value)}
              onBlur={e => { if (e.target.value) applyType(e.target.value) }}
              onKeyDown={e => { if (e.key === 'Enter') applyType(e.target.value) }}
            />
            <datalist id="hm-type-list">
              {options.types.map(t => <option key={t} value={t} />)}
            </datalist>
          </div>

          {/* Operator autocomplete */}
          <div className={styles.searchGroup}>
            <input
              id="hm-op-input"
              className={styles.searchInput}
              list="hm-op-list"
              placeholder="Filter by operator…"
              value={opInput}
              onFocus={handleFilterFocus}
              onChange={e => setOpInput(e.target.value)}
              onBlur={e => { if (e.target.value) applyOperator(e.target.value) }}
              onKeyDown={e => { if (e.key === 'Enter') applyOperator(e.target.value) }}
            />
            <datalist id="hm-op-list">
              {options.operators.map(o => <option key={o} value={o} />)}
            </datalist>
          </div>

          {filterMode !== 'metric' && (
            <button className={styles.clearBtn} onClick={clearFilters}>Clear</button>
          )}

          <div className={styles.sep} />

          {/* Bucket size */}
          {BUCKETS.map(b => (
            <button
              key={b.value}
              className={bucketMins === b.value ? styles.btnActive : styles.btn}
              onClick={() => setBucketMins(b.value)}
            >{b.label}</button>
          ))}
        </div>
      </div>

      <RequestState resource={chart} name="the chart" />
      {!chart.data ? null : data.length === 0 ? (
        <div className={styles.empty}>No data for this selection.</div>
      ) : (
        /* Fixed-height heatmap: cells resize to fill the space */
        <div className={styles.heatmapWrap} style={{ height: GRID_HEIGHT }}>
          {/* Top-left corner */}
          <div className={styles.corner} />

          {/* X-axis: day labels */}
          <div className={styles.xAxis}>
            {allDays.map((d, i) => (
              <div key={d} className={styles.dayLabel} title={d}>{dayLabels[i]}</div>
            ))}
          </div>

          {/* Y-axis: hour labels positioned absolutely */}
          <div className={styles.yAxis}>
            {hourLabels.map(({ label, pct }) => (
              <div key={label} className={styles.hourLabel} style={{ top: `${pct}%` }}>
                {label}
              </div>
            ))}
          </div>

          {/* Data cells — CSS grid fills remaining space */}
          <div
            className={styles.cells}
            onKeyDown={e => navigateHeatmap(e, DAYS)}
            style={{ '--rows': numBuckets, '--cols': DAYS }}
          >
            {Array.from({ length: numBuckets }, (_, i) => {
              const bucket = numBuckets - 1 - i  // reversed: row 0 = last bucket (end of day)
              return allDays.map(day => {
                const key = `${day}-${bucket}`
                const row = byKey[key]
                const seconds = bucketMins * 60
                const start = Date.parse(day) / 1000 + bucket * seconds
                const available = row?.value != null
                const detail = available
                  ? `${row.value.toFixed(2)} avg` + (row.observed_minutes != null ? ` · ${row.observed_minutes}/${bucketMins} min observed` : '')
                  : start > Date.now() / 1000 ? 'Future' : 'No observations'
                return (
                  <button
                    key={`${bucket}-${day}`}
                    type="button"
                    tabIndex={key === tabKey ? 0 : -1}
                    onFocus={() => setFocused(key)}
                    disabled={!available || !onSelectTime}
                    aria-label={`${day} ${formatBucket(bucket, bucketMins)} UTC · ${detail}`}
                    onClick={() => onSelectTime(start, seconds)}
                    className={styles.cell}
                    style={{ background: available ? cellColor(row.value, maxVal) : 'transparent' }}
                    onMouseEnter={e => handleMouseEnter(e, day, bucket, detail)}
                    onMouseLeave={() => setTooltip(null)}
                  />
                )
              })
            })}
          </div>
        </div>
      )}

      {tooltip && data.length > 0 && (
        <div
          className={styles.tooltip}
          style={{ left: tooltip.x + 14, top: tooltip.y - 44 }}
        >
          <div className={styles.tooltipTime}>
            {tooltip.day} · {formatBucket(tooltip.bucket, bucketMins)} UTC
          </div>
          <div className={styles.tooltipVal}>{tooltip.value}</div>
        </div>
      )}
    </div>
  )
}
