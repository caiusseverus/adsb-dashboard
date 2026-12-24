import { navigateHeatmap } from './heatmapNavigation'
import { useHistoryData } from './useHistoryData'
import { RequestState } from './RequestState'
import { useState, useRef, useMemo } from 'react'
import styles from './HourlyHeatmap.module.css'
import { TYPE_GROUPS } from '../utils/typeGroups'
import { HATCH, heatColour } from '../utils/heatScale'
import { HeatKey } from './HeatKey'
import FilterField from './FilterField'
import { loadHeatmapOptions } from '../utils/heatmapOptions'
import { useUrlState } from '../hooks/useUrlState'

const DAYS = 30
// On a phone a quarter of an hour is too small to press.
const NARROW = window.matchMedia('(max-width: 700px)').matches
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

// Where the chart is wider than the page, it opens at the latest day.
const showLatest = element => { if (element) element.scrollLeft = element.scrollWidth }

export default function HourlyHeatmap({ onSelectTime }) {
  const [metric, setMetric] = useUrlState('hourly', 'ac_total', METRICS.map(m => m.value))
  const [bucketMins, setBucketMins] = useUrlState('hourly-step', NARROW ? 60 : 15, BUCKETS.map(b => b.value))
  const [groupName, setGroup] = useUrlState('hourly-group', '')
  const group = GROUPS.find(g => g.value === groupName) ?? null
  const [typeCode, setTypeCode] = useUrlState('hourly-type', '')
  const [operator, setOperator] = useUrlState('hourly-operator', '')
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
  const chart = useHistoryData(url, false, bucketMins)
  const { data = [], today, view: step } = chart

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

  const numBuckets = Math.round((24 * 60) / step)

  const byKey = {}
  data.forEach(row => { byKey[`${row.day}-${row.bucket}`] = row })
  const first = data.find(row => row.value != null)
  const tabKey = byKey[focused] ? focused : `${first?.day}-${first?.bucket}`
  const maxVal = Math.max(...data.map(d => d.value), 1)

  // Align each hour with its first bucket, including at 15-minute resolution.
  // Midnight (00:00) is at the bottom; 23:00 at the top.
  const hourLabels = Array.from({ length: 24 }, (_, h) => ({
    label: `${String(h).padStart(2, '0')}:00`,
    pct: ((24 - h - step / 120) / 24) * 100,
  }))

  function handleMouseEnter(e, day, bucket, value) {
    const rect = containerRef.current?.getBoundingClientRect()
    if (!rect) return
    setTooltip({ x: e.clientX - rect.left, y: e.clientY - rect.top, day, bucket, value })
  }

  function applyType(val) {
    setTypeCode(val.toUpperCase())
    setOperator('')
    setGroup('')
  }

  function applyOperator(val) {
    setOperator(val)
    setTypeCode('')
    setGroup('')
  }

  function clearFilters() {
    setTypeCode('')
    setOperator('')
    setGroup('')
  }

  return (
    <div className={styles.container} ref={containerRef}>
      <div className={styles.header}>
        <h2 className={styles.heading}>Aircraft by hour · last {DAYS} days · UTC</h2>
        <div className={styles.controls}>
          {/* Metric buttons — hidden when a filter is active */}
          {filterMode === 'metric' && METRICS.map(m => (
            <button
              key={m.value}
              aria-pressed={metric === m.value}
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
              aria-label="Aircraft type group"
              value={group?.value ?? ''}
              onChange={e => {
                const val = e.target.value
                setGroup(val)
              }}
            >
              <option value="">All types</option>
              {GROUPS.map(g => <option key={g.value} value={g.value}>{g.label}</option>)}
            </select>
          )}

          <div className={styles.sep} />

          {/* Type autocomplete */}
          <FilterField className={styles.searchInput} label="Filter by type" value={typeCode} options={options.types}
            onFocus={handleFilterFocus} onApply={applyType} />

          {/* Operator autocomplete */}
          <FilterField className={styles.searchInput} label="Filter by operator" value={operator} options={options.operators}
            onFocus={handleFilterFocus} onApply={applyOperator} />

          {filterMode !== 'metric' && (
            <button onClick={clearFilters}>Clear</button>
          )}

          <div className={styles.sep} />

          {/* Bucket size */}
          {BUCKETS.map(b => (
            <button
              key={b.value}
              aria-pressed={bucketMins === b.value}
              onClick={() => setBucketMins(b.value)}
            >{b.label}</button>
          ))}
        </div>
      </div>

      {!chart.old && <RequestState resource={chart} name="the chart" />}
      {!chart.data ? null : data.length === 0 ? (
        <div className={styles.empty}>No data for this selection.</div>
      ) : (
        /* Fixed-height heatmap: cells resize to fill the space */
        <div className={chart.old ? `${styles.scrollWrap} ${styles.old}` : styles.scrollWrap} aria-busy={chart.old} ref={showLatest}><div className={styles.heatmapWrap} style={{ height: GRID_HEIGHT }}>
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
                const seconds = step * 60
                const start = Date.parse(day) / 1000 + bucket * seconds
                const available = row?.value != null
                const detail = available
                  ? `${row.value.toFixed(1)} aircraft` + (row.observed_minutes < step * 0.9 ? ' · partly recorded' : '')
                  : start > Date.now() / 1000 ? 'Future' : 'No data'
                return (
                  <button
                    key={`${bucket}-${day}`}
                    type="button"
                    tabIndex={key === tabKey ? 0 : -1}
                    onFocus={() => setFocused(key)}
                    disabled={!available || !onSelectTime}
                    aria-label={`${day} ${formatBucket(bucket, step)} UTC · ${detail}`}
                    onClick={() => onSelectTime(start, seconds)}
                    className={styles.cell}
                    style={{ background: available ? heatColour(row.value, maxVal) : start > Date.now() / 1000 ? 'transparent' : HATCH }}
                    onMouseEnter={e => handleMouseEnter(e, day, bucket, detail)}
                    onMouseLeave={() => setTooltip(null)}
                  />
                )
              })
            })}
          </div>
        </div></div>
      )}
      {chart.data && data.length > 0 && <div className={styles.key}><HeatKey max={maxVal} unit="aircraft" gaps="No data" /></div>}

      {tooltip && data.length > 0 && (
        <div
          className={styles.tooltip}
          style={{ left: tooltip.x + 14, top: tooltip.y - 44 }}
        >
          <div className={styles.tooltipTime}>
            {tooltip.day} · {formatBucket(tooltip.bucket, step)} UTC
          </div>
          <div className={styles.tooltipVal}>{tooltip.value}</div>
        </div>
      )}
    </div>
  )
}
