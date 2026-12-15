import { useEffect, useState } from 'react'
import styles from './WatchReturns.module.css'

export default function WatchReturns({ arrivals, onSelect }) {
  const [alerts, setAlerts] = useState([])
  useEffect(() => {
    if (arrivals.length) setAlerts(old => [...arrivals, ...old].slice(0, 4))
  }, [arrivals])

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
