import { useState } from 'react'
import DataTable from '../components/DataTable'
import { CommBStats } from './CommBShared'
import styles from './CommBCapabilities.module.css'

// BDS 1,7 availability bits, in transmission order. Comparability comes from the decoder.
const registers = [
  ['0,5', 'Airborne position'], ['0,6', 'Surface position'], ['0,7', 'Status'],
  ['0,8', 'Identification and category'], ['0,9', 'Airborne velocity'], ['0,A', 'Event-driven information'],
  ['2,0', 'Aircraft identification'], ['2,1', 'Registration number'], ['4,0', 'Selected vertical intention'],
  ['4,1', 'Next waypoint identifier'], ['4,2', 'Next waypoint position'], ['4,3', 'Next waypoint information'],
  ['4,4', 'Routine weather'], ['4,5', 'Weather hazards'], ['4,8', 'VHF channel'],
  ['5,0', 'Track and turn'], ['5,1', 'Coarse position'], ['5,2', 'Fine position'],
  ['5,3', 'Air-referenced state'], ['5,4', 'Waypoint 1'], ['5,5', 'Waypoint 2'],
  ['5,6', 'Waypoint 3'], ['5,F', 'Quasi-static parameters'], ['6,0', 'Heading and speed'],
]

function value(n, total, percent) {
  if (n == null || !total) return '—'
  if (!percent) return n.toLocaleString()
  const share = 100 * n / total
  if (n > 0 && share < 0.1) return '<0.1%'
  if (n < total && share > 99.9) return '>99.9%'
  return share.toFixed(1) + '%'
}

function RegisterDetail({ row, total, without, percent }) {
  const { bit, advertised, heard, both, heard_without_report: other } = row
  const [code, label] = registers[bit - 1]
  return (
    <div className={styles.detail}>
      <h3>Bit {bit} · BDS {code} · {bit <= 6 && 'Extended squitter · '}{label}</h3>
      {row.comparable ? <>
        {total > 0 && <dl className={styles.groups}>
          {[
            ['Both', both],
            ['Advertised only', advertised - both],
            ['Heard only', heard - both],
            ['Neither', total - advertised - heard + both],
          ].map(([name, n]) => (
            <div key={name}><dt>{name}</dt><dd>{value(n, total, percent)}</dd></div>
          ))}
        </dl>}
        <p>Without a BDS 1,7 report · {without
          ? <>Heard BDS {code} from <strong>{other.toLocaleString()} of {without.toLocaleString()}</strong> addresses.</>
          : 'No addresses in this group.'}</p>
      </> : <p>The decoder cannot compare this bit with a Comm-B reply.
        {bit <= 6 && ' The comparison excludes ADS-B broadcasts.'}</p>}
      {bit === 13 && <p className={styles.caution}>Rare BDS 4,4 matches are unverified weather candidates. Other replies can fit this format.</p>}
    </div>
  )
}

export default function CommBCapabilities({ data, bit, setBit }) {
  const [allBits, setAllBits] = useState(false)
  const [percentages, setPercentages] = useState(false)
  const total = data.with_report
  const without = data.addresses - total
  const selected = data.rows.find(row => String(row.bit) === bit)
  const showAll = allBits || selected?.comparable === false
  const percent = percentages && total > 0

  function comparableOnly() {
    if (selected?.comparable === false) setBit('none')
    setAllBits(false)
  }

  const columns = [
    {
      key: 'bit', label: 'Register', value: row => row.bit,
      cell: row => {
        const [code, label] = registers[row.bit - 1]
        return <><span className={styles.code}>{code}</span> {label}</>
      },
    },
    ...[['advertised', 'Advertised'], ['heard', 'Heard'], ['both', 'Both'], ['changed', 'Bit changed']]
      .map(([key, label]) => ({
        key, label, num: true, value: row => row[key], cell: row => value(row[key], total, percent),
      })),
  ]

  return <>
    <CommBStats items={[
      ['Distinct addresses', data.addresses.toLocaleString()],
      ['With BDS 1,7', total.toLocaleString()],
      ['Without a report', without.toLocaleString()],
      ['Availability changed', data.changed.toLocaleString()],
    ]} />
    <section className={styles.section}>
      <div className={styles.toolbar}>
        <h2>Register availability</h2>
        <div className={styles.buttons} role="group" aria-label="Registers">
          <button type="button" aria-pressed={!showAll} onClick={comparableOnly}>Comparable</button>
          <button type="button" aria-pressed={showAll} onClick={() => setAllBits(true)}>All 24 bits</button>
        </div>
        <div className={styles.buttons} role="group" aria-label="Display values">
          <button type="button" aria-pressed={!percent} onClick={() => setPercentages(false)}>Counts</button>
          <button type="button" aria-pressed={percent} disabled={!total} onClick={() => setPercentages(true)}>Percentages</button>
        </div>
      </div>
      {total ? <p>Among <strong>{total.toLocaleString()}</strong> addresses with BDS 1,7 reports · {data.reports.toLocaleString()} reports
        {' '}in total · {data.repeated.toLocaleString()} addresses sent more than one.</p>
        : <p>No BDS 1,7 reports in this interval. Open a comparable register to see replies from addresses without a report.</p>}
      <DataTable label="Register availability" columns={columns} sort="bit"
        rows={showAll ? data.rows : data.rows.filter(row => row.comparable)}
        rowKey={row => String(row.bit)} open={bit} onOpen={id => {
          setAllBits(showAll)
          setBit(id ?? 'none')
        }}
        detail={row => <RegisterDetail row={row} total={total} without={without} percent={percent} />} />
      <div className={styles.notes}>
        <p>Advertised means the availability bit was set at least once.
          Heard means the decoder chose that register for at least one Comm-B reply. The two can occur at different times.</p>
        <p>Bit changed counts addresses that reported both values of that bit. A radar may never request an advertised register.
          A dash means there is no comparison or no group to measure.</p>
      </div>
    </section>
  </>
}
