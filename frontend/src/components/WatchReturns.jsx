import { useEffect, useRef, useState } from 'react'
import { watchReturns } from '../utils/watchReturns'
import styles from './WatchReturns.module.css'

export default function WatchReturns({ entries, aircraft, onSelect }) {
  const history = useRef(new Map())
  const [alerts, setAlerts] = useState([])
  useEffect(() => {
    if (!entries?.length || !aircraft) {
      history.current.clear()
      return
    }
    const { next, arrivals } = watchReturns(history.current, entries, aircraft, Date.now() / 1000)
    history.current = next
    if (arrivals.length) setAlerts(old => [...arrivals, ...old].slice(0, 4))
  }, [entries, aircraft])

  useEffect(() => {
    if (!alerts.length) return
    const id = setTimeout(() => setAlerts([]), 20000)
    return () => clearTimeout(id)
  }, [alerts])

  if (!alerts.length) return null
  return (
    <aside role="status" className={styles.alert}>
      Back in range
      {alerts.map(({ icao, label }) => (
        <button key={icao} onClick={() => { setAlerts([]); onSelect(icao) }}>{label}</button>
      ))}
      <button aria-label="Dismiss watchlist alerts" onClick={() => setAlerts([])}>×</button>
    </aside>
  )
}
