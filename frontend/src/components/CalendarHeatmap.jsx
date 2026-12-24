import { navigateHeatmap } from './heatmapNavigation'
import { useHistoryData } from './useHistoryData'
import { RequestState } from './RequestState'
import { useState, useMemo, useRef } from 'react'
import styles from './CalendarHeatmap.module.css'
import { TYPE_GROUPS } from '../utils/typeGroups'
import { useUrlState } from '../hooks/useUrlState'
import { HATCH, heatColour } from '../utils/heatScale'
import { HeatKey } from './HeatKey'


const METRICS = [
  { value: 'ac_peak',           label: 'Peak aircraft',    url: null },
  { value: 'ac_civil_peak',     label: 'Peak civil',       url: null },
  { value: 'ac_military_peak',  label: 'Peak military',    url: null },
  { value: 'unique_aircraft',   label: 'Unique aircraft',  url: null },
  { value: 'new_aircraft',      label: 'New aircraft',     url: '/api/history/calendar/new_aircraft' },
  { value: 'military_aircraft', label: 'Military aircraft',     url: '/api/history/calendar/military_aircraft' },
  { value: 'notable_sightings', label: 'Notable aircraft',      url: '/api/history/calendar/notable_sightings' },
  { value: 'msg_total',         label: 'Total messages',   url: null },
  { value: 'msg_max',           label: 'Busiest message rate',       url: null },
]

const GROUPS = TYPE_GROUPS

const MONTH_OPTIONS = [3, 6, 12, 18, 24]
const DAY_NAMES = ['Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun']

function buildWeeks(dataByDate, months, today) {
  const cur = new Date(today)
  const day = cur.getUTCDate()
  // Clamp to the last day of the destination month, then rewind to Monday.
  cur.setUTCMonth(cur.getUTCMonth() - months + 1, 0)
  cur.setUTCDate(Math.min(day, cur.getUTCDate()))
  cur.setUTCDate(cur.getUTCDate() - (cur.getUTCDay() + 6) % 7)

  const weeks = []
  while (cur.getTime() <= today) {
    const week = []
    for (let d = 0; d < 7; d++) {
      const date = cur.toISOString().slice(0, 10)
      week.push({ date, value: dataByDate[date] ?? null, future: cur.getTime() > today })
      cur.setUTCDate(cur.getUTCDate() + 1)
    }
    weeks.push(week)
  }
  return weeks
}

function buildMonthLabels(weeks) {
  const labels = []
  let lastMonth = null
  weeks.forEach((week, wi) => {
    const month = week[0].date.slice(0, 7)
    if (month !== lastMonth) {
      const d = new Date(week[0].date + 'T00:00:00Z')
      labels.push({
        col: wi,
        label: d.toLocaleDateString(undefined, { month: 'short', timeZone: 'UTC' }),
      })
      lastMonth = month
    }
  })
  return labels
}

function buildGroupUrl(group, months) {
  if (!group) return null
  if (group.category) return `/api/history/calendar/group?months=${months}&category=${group.category}`
  return `/api/history/calendar/group?months=${months}&types=${group.types.join(',')}`
}

// Where the calendar is wider than the page, it opens at the latest week.
const showLatest = element => { if (element) element.scrollLeft = element.scrollWidth }

export default function CalendarHeatmap({ onSelectTime }) {
  const [metric, setMetric] = useUrlState('calendar', 'ac_peak', METRICS.map(m => m.value))
  const [groupName, setGroup] = useUrlState('calendar-group', '')
  const group = GROUPS.find(g => g.value === groupName) ?? null
  const [months, setMonths] = useUrlState('calendar-months', 12, MONTH_OPTIONS)
  const [tooltip, setTooltip] = useState(null)
  const containerRef = useRef(null)
  const [focused, setFocused] = useState(null)

  let url
  if (group) {
    url = buildGroupUrl(group, months)
  } else {
    const m = METRICS.find(x => x.value === metric)
    url = m?.url
      ? `${m.url}?months=${months}`
      : `/api/history/calendar?metric=${metric}&months=${months}`
  }

  const chart = useHistoryData(url, false, {
    months,
    activeLabel: group ? group.label : METRICS.find(m => m.value === metric).label,
    unit: group ? 'aircraft' : { msg_total: 'messages', msg_max: 'messages/s' }[metric] ?? 'aircraft',
  })
  const { data = [], today } = chart
  const { months: shownMonths, activeLabel, unit } = chart.view

  const dataByDate = useMemo(() => {
    const m = {}
    data.forEach(({ date, value }) => { m[date] = value })
    return m
  }, [data])

  const tabDate = dataByDate[focused] != null
    ? focused : data.find(row => row.value != null)?.date
  const maxVal = useMemo(() => Math.max(...data.map(d => d.value), 1), [data])
  const weeks = useMemo(() => buildWeeks(dataByDate, shownMonths, today), [dataByDate, shownMonths, today])
  const monthLabels = useMemo(() => buildMonthLabels(weeks), [weeks])

  function handleCellMouse(e, date, value) {
    const rect = containerRef.current?.getBoundingClientRect()
    if (!rect) return
    setTooltip({ x: e.clientX - rect.left, y: e.clientY - rect.top, date, value })
  }

  return (
    <div className={styles.container} ref={containerRef}>
      <div className={styles.header}>
        <h2 className={styles.heading}>Activity calendar</h2>
        <div className={styles.controls}>
          <select
            aria-label="What to show"
            value={group ? `group:${group.value}` : metric}
            onChange={e => {
              const val = e.target.value
              if (val.startsWith('group:')) {
                setGroup(val.slice(6))
              } else {
                setMetric(val)
                setGroup('')
              }
            }}
          >
            <optgroup label="Metrics">
              {METRICS.map(m => <option key={m.value} value={m.value}>{m.label}</option>)}
            </optgroup>
            <optgroup label="Type groups">
              {GROUPS.map(g => <option key={g.value} value={`group:${g.value}`}>{g.label}</option>)}
            </optgroup>
          </select>
          <select
            aria-label="Period"
            value={months}
            onChange={e => setMonths(Number(e.target.value))}
          >
            {MONTH_OPTIONS.map(m => <option key={m} value={m}>{m} months</option>)}
          </select>
        </div>
      </div>

      {!chart.old && <RequestState resource={chart} name="the chart" />}
      {!chart.data ? null : data.length === 0 ? (
        <div className={styles.empty}>No data for this selection.</div>
      ) : (
        <div className={chart.old ? `${styles.scrollWrap} ${styles.old}` : styles.scrollWrap} aria-busy={chart.old} ref={showLatest}>
          <div className={styles.calWrap} style={{ '--weeks': weeks.length }}>
            {/* Month labels */}
            <div className={styles.monthRow}>
              <div className={styles.dayNameSpacer} />
              <div className={styles.monthLabels}>
                {monthLabels.map(({ col, label }) => (
                  <span
                    key={col}
                    className={styles.monthLabel}
                    style={{ left: `${(col / weeks.length) * 100}%` }}
                  >{label}</span>
                ))}
              </div>
            </div>
            {/* Day rows */}
            <div className={styles.body}>
              <div className={styles.dayNames}>
                {DAY_NAMES.map(d => (
                  <div key={d} className={styles.dayName}>{d}</div>
                ))}
              </div>
              <div className={styles.weekGrid} onKeyDown={e => navigateHeatmap(e, weeks.length, true)}>
                {weeks.map((week, wi) => (
                  <div key={wi} className={styles.week}>
                    {week.map(({ date, value, future }) => (
                      <button
                        key={date}
                        type="button"
                        tabIndex={date === tabDate ? 0 : -1}
                        onFocus={() => setFocused(date)}
                        disabled={future || value == null || !onSelectTime}
                        aria-label={`${date} · ${value == null ? 'No data' : activeLabel + ': ' + value.toLocaleString()}`}
                        onClick={() => onSelectTime(Date.parse(date) / 1000, 86400)}
                        className={future ? styles.futureCell : styles.cell}
                        style={{ background: future ? 'transparent' : value == null ? HATCH : heatColour(value, maxVal) }}
                        onMouseEnter={future ? undefined : e => handleCellMouse(e, date, value)}
                        onMouseLeave={() => setTooltip(null)}
                      />
                    ))}
                  </div>
                ))}
              </div>
            </div>
            <div className={styles.legend}><HeatKey max={maxVal} unit={unit} gaps="No data" /></div>
          </div>
        </div>
      )}

      {tooltip && data.length > 0 && (
        <div
          className={styles.tooltip}
          style={{ left: tooltip.x + 12, top: tooltip.y - 48 }}
        >
          <div className={styles.tooltipDate}>{tooltip.date}</div>
          <div className={styles.tooltipVal}>
            {tooltip.value == null ? 'No data' : `${activeLabel}: ${tooltip.value.toLocaleString()}`}
          </div>
        </div>
      )}
    </div>
  )
}
