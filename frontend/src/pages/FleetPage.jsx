import { BarChart, Bar, XAxis, YAxis, CartesianGrid, Tooltip, ResponsiveContainer } from 'recharts'
import { formatOperator } from '../utils/formatOperator'
import { useState } from 'react'
import { RequestState, Updated } from '../components/RequestState'
import { FleetRefresh, useFleetData } from '../hooks/useFleetData'
import { useUrlState } from '../hooks/useUrlState'
import styles from './FleetPage.module.css'
import FleetTypesTable from '../components/FleetTypesTable'

const SINCE_OPTIONS = [
  { value: null, label: 'All time' },
  { value: 90,   label: '90d' },
  { value: 30,   label: '30d' },
  { value: 7,    label: '7d' },
  { value: 1,    label: '24h' },
]

function Card({ title, children, controls }) {
  return (
    <section className={styles.card}>
      <div className={styles.cardHeader}>
        <h3 className={styles.cardTitle}>{title}</h3>
        {controls && <div className={styles.cardControls}>{controls}</div>}
      </div>
      {children}
    </section>
  )
}

function Empty({ resource }) {
  if (!resource.data) return <RequestState resource={resource} name="data" />
  return <p className={styles.empty} role="status">No matching records for this selection.</p>
}

function Comparison({ value, previous }) {
  if (previous == null) return null
  const difference = value - previous
  return (
    <span className={styles.statSub}>
      {difference > 0 ? '+' : ''}{difference.toLocaleString()} vs previous {previous.toLocaleString()}
    </span>
  )
}

function SummaryRow({ since, explore, onRefresh }) {
  const result = useFleetData('summary', since)
  const { data } = result
  if (!data) return <Card title="Fleet summary"><Empty resource={result} /></Card>

  const missing = data.total - data.with_registration
  const percentage = data.total ? data.with_registration / data.total * 100 : 0
  const coverage = !data.total ? '—' : !missing ? '100%' :
    percentage >= 99.95 ? '>99.9%' : percentage.toFixed(1) + '%'
  const stats = [
    ['Total aircraft', data.total, 'all_aircraft'],
    ['Reg resolved', coverage, 'registered', missing.toLocaleString() + ' missing'],
    ['Military', data.military, 'military'],
    // Null without a home country, when a count of 0 would be wrong.
    ...(data.foreign_military == null ? [] : [['Foreign military', data.foreign_military, 'foreign_military']]),
    ['Interesting', data.interesting, 'interesting'],
    ['Rare', data.rare, 'rare'],
    ['Seen once', data.first_seen, 'unique_sighting', 'One lifetime session'],
  ]
  if (since) stats.push(['New aircraft', data.new_aircraft, 'new', 'First seen in period'])

  return (
    <Card title="Fleet summary" controls={<>
      <span className={styles.hint}>Select a metric to see matching aircraft</span>
      <Updated at={result.at} onRefresh={onRefresh} />
    </>}>
      <RequestState resource={result} name="the summary" />
      <div className={styles.summaryGrid}>
        {stats.map(([label, value, flag, note]) => (
          <button key={flag} className={styles.statBlock} onClick={() => explore({ flag })}>
            <span className={styles.statLabel}>{label}</span>
            <span className={styles.statValue}>{(value ?? 0).toLocaleString()}</span>
            {note && <span className={styles.statSub}>{note}</span>}
          </button>
        ))}
      </div>
      <div className={styles.activity}>
        {['visits', 'visited_aircraft'].map(key => (
          <button key={key} className={styles.statBlock} onClick={() => explore({ flag: 'visited' })}>
            <span className={styles.statLabel}>{key === 'visits' ? 'Visits' : 'Distinct visitors'}</span>
            <span className={styles.statValue}>{data[key]?.toLocaleString() ?? '—'}</span>
            <Comparison value={data[key]} previous={data.previous?.[key]} />
          </button>
        ))}
        <p className={styles.hint}>
          The registry and visit history update separately. Fleet counts use the registry’s last seen time.
          {' '}Visits and distinct visitors use visit start times, so aircraft totals can differ.
          {since && ' Changes compare the preceding ' + (since === 1 ? '24 hours.' : since + ' days.')}
        </p>
      </div>
    </Card>
  )
}

// Ranked bars use real buttons so labels, counts and drill-downs work on touch and keyboard.
function HBarChart({ result, label, detail, valueKey = 'count', unit = 'aircraft', onSelect, color }) {
  const { data } = result
  if (!data?.length) return <Empty resource={result} />
  const maximum = Math.max(1, ...data.map(row => row[valueKey]))
  return (<>
    <RequestState resource={result} name="data" />
    <ol className={styles.bars}>
      {data.map((row, i) => {
        const value = row[valueKey]
        const description = [label(row), detail(row), value.toLocaleString() + ' ' + unit].filter(Boolean).join(' · ')
        return (
          <li key={i}>
            <button className={styles.bar} title={description} aria-label={description} onClick={() => onSelect(row)}>
              <span className={styles.barLabel}>{label(row)}</span>
              <span className={styles.track}>
                <span style={{ width: (value / maximum * 100) + '%', backgroundColor: color?.(row) }} />
              </span>
              <span className={styles.barValue}>{value.toLocaleString()}</span>
            </button>
          </li>
        )
      })}
    </ol>
  </>)
}

function MilFilter({ value, onChange }) {
  return ['all', 'civil', 'military'].map(f => (
    <button key={f} aria-pressed={value === f} className={value === f ? styles.btnActive : styles.btn}
      onClick={() => onChange(f)}>
      {f.charAt(0).toUpperCase() + f.slice(1)}
    </button>
  ))
}

const AIRFRAME = { L: 'Landplane', H: 'Helicopter', A: 'Amphibian', G: 'Gyrocopter', T: 'Tiltrotor', S: 'Seaplane' }
const ENGINE_TYPE = { P: 'Piston', T: 'Turboprop', J: 'Jet', E: 'Electric' }

function describeCategory(cat) {
  if (!cat || cat.length < 1) return cat
  const frame = AIRFRAME[cat[0]] || cat[0]
  const engType = cat.length >= 3 ? ENGINE_TYPE[cat[2]] : null
  const engCount = cat.length >= 2 && /\d/.test(cat[1]) ? cat[1] : null
  const parts = [frame]
  if (engCount) parts.push(`${engCount}-engine`)
  if (engType) parts.push(engType)
  return parts.join(' ')
}

const COMPOSITION = [
  {
    title: 'Top aircraft types', endpoint: 'types', field: 'type_code',
    detail: d => [d.type_name, d.type_category, d.wtc && 'WTC ' + d.wtc].filter(Boolean).join(' · '),
  },
  {
    title: 'Operators / owners', endpoint: 'operators', field: 'operator',
    label: d => formatOperator(d.operator_display || d.operator),
  },
  { title: 'Registration country', endpoint: 'countries', field: 'country' },
  {
    title: 'Type categories', endpoint: 'categories', field: 'type_category',
    detail: d => describeCategory(d.type_category),
  },
]

function CompositionChart({ since, explore, title, endpoint, field, label, detail }) {
  const [filter, setFilter] = useUrlState(endpoint, 'all', ['all', 'military', 'civil'])
  const options = filter === 'all' ? {} : { military: filter === 'military' ? 1 : 0 }
  const result = useFleetData(endpoint, since, options)
  return (
    <Card title={title} controls={<MilFilter value={filter} onChange={setFilter} />}>
      <HBarChart result={result} label={label || (d => d[field])}
        detail={detail || (d => d.military_count ? d.military_count.toLocaleString() + ' military' : '')}
        onSelect={d => explore({ ...options, [field]: d[field] })} />
    </Card>
  )
}

function ManufactureYears({ since, explore }) {
  const result = useFleetData('ages', since)
  const { data } = result
  if (!data?.length) return <Card title="Year of manufacture"><Empty resource={result} /></Card>
  const picker = (
    <select aria-label="View aircraft by year" className={styles.btn} value=""
      onChange={e => explore({ year: e.target.value })}>
      <option value="" disabled>View year…</option>
      {data.map(d => <option key={d.year} value={d.year}>{d.year} ({d.count.toLocaleString()})</option>)}
    </select>
  )
  return (
    <Card title="Year of manufacture" controls={picker}>
      <RequestState resource={result} name="data" />
      <ResponsiveContainer width="100%" height={200}>
        <BarChart data={data} margin={{ top: 8, right: 16, bottom: 24, left: 0 }}>
          <CartesianGrid stroke="#30363d" vertical={false} />
          <XAxis dataKey="year" tick={{ fill: '#a4aeb8', fontSize: 11 }} angle={-45} textAnchor="end" />
          <YAxis tick={{ fill: '#a4aeb8', fontSize: 11 }} width={46} allowDecimals={false} />
          <Tooltip contentStyle={{ background: '#161b22', border: '1px solid #30363d', fontSize: 12 }}
            formatter={v => [v.toLocaleString(), 'Aircraft']} />
          <Bar dataKey="count" fill="#388bfd" isAnimationActive={false} radius={[2, 2, 0, 0]}
            cursor="pointer" onClick={d => explore({ year: d.payload.year })} />
        </BarChart>
      </ResponsiveContainer>
    </Card>
  )
}

function TopAircraftChart({ since, military, onSelectIcao }) {
  const result = useFleetData('top_aircraft', since, military ? { military: 1 } : {})
  return (
    <Card title={military ? 'Military aircraft by visits' : 'Aircraft by visits'}>
      <HBarChart result={result} label={d => d.registration || d.icao}
        detail={d => [d.icao, d.type_code, d.operator_display || d.operator, d.country].filter(Boolean).join(' · ')}
        color={d => d.military ? '#bc8cff' : '#388bfd'} valueKey="visit_count" unit="visits"
        onSelect={d => onSelectIcao(d.icao)} />
    </Card>
  )
}

function TopRoutes({ since, explore }) {
  const result = useFleetData('top_routes', since)
  return (
    <Card title="Top routes by visits">
      <HBarChart result={result} label={d => d.origin + ' → ' + d.dest}
        detail={d => [d.origin_name, d.dest_name].filter(Boolean).join(' → ')}
        color={() => '#3fb950'} unit="visits"
        onSelect={d => explore({ flag: 'visited', origin: d.origin, dest: d.dest })} />
    </Card>
  )
}

function TopAirports({ since, explore }) {
  const [direction, setDirection] = useUrlState('airports', 'origin', ['origin', 'dest'])
  const result = useFleetData('top_airports', since, { direction })
  const controls = ['origin', 'dest'].map(d => (
    <button key={d} aria-pressed={direction === d} className={direction === d ? styles.btnActive : styles.btn}
      onClick={() => setDirection(d)}>
      {d === 'origin' ? 'Origins' : 'Destinations'}
    </button>
  ))
  return (
    <Card title="Top airports by visits" controls={controls}>
      <HBarChart result={result} label={d => d.airport} detail={d => d.name}
        color={() => '#bc8cff'} unit="visits"
        onSelect={d => explore({ flag: 'visited', [direction]: d.airport })} />
    </Card>
  )
}

export default function FleetPage({ onSelectIcao, onExplore }) {
  const [since, setSince] = useUrlState('days', null, SINCE_OPTIONS.map(o => o.value))
  const [refresh, setRefresh] = useState(0)
  const explore = filters => onExplore({ days: since, flag: 'all_aircraft', ...filters })
  return (
    <FleetRefresh.Provider value={refresh}><main className={styles.main}>
      <div className={styles.sinceBar}>
        <span className={styles.sinceLabel}>Timeframe</span>
        {SINCE_OPTIONS.map(opt => (
          <button key={String(opt.value)} aria-pressed={since === opt.value}
            className={since === opt.value ? styles.btnActive : styles.btn}
            onClick={() => setSince(opt.value)}>{opt.label}</button>
        ))}
        <nav aria-label="Fleet sections" className={styles.links}>
          {['Composition', 'Aircraft explorer', 'Activity'].map(name => (
            <button key={name} className={styles.btn}
              onClick={() => document.getElementById('fleet-' + name.split(' ')[0]).focus()}>{name}</button>
          ))}
        </nav>
      </div>
      <SummaryRow since={since} explore={explore} onRefresh={() => setRefresh(n => n + 1)} />
      <h2 id="fleet-Composition" tabIndex={-1}>Composition <span>Aircraft by group · select a bar to view Sightings</span></h2>
      <div className={styles.row}>
        {COMPOSITION.map(chart => <CompositionChart key={chart.endpoint} {...chart} since={since} explore={explore} />)}
      </div>
      <ManufactureYears since={since} explore={explore} />
      <h2 id="fleet-Aircraft" tabIndex={-1}>Aircraft explorer <span>Expand a row to see individual airframes</span></h2>
      <FleetTypesTable key={since} since={since} onSelectIcao={onSelectIcao} explore={explore} />
      <h2 id="fleet-Activity" tabIndex={-1}>Activity <span>Recorded visits · select an aircraft for its history</span></h2>
      <div className={styles.row}>
        <TopRoutes since={since} explore={explore} />
        <TopAirports since={since} explore={explore} />
        <TopAircraftChart since={since} onSelectIcao={onSelectIcao} />
        <TopAircraftChart since={since} military onSelectIcao={onSelectIcao} />
      </div>
    </main></FleetRefresh.Provider>
  )
}
