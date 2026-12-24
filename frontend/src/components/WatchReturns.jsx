import { useEffect, useState } from 'react'
import styles from './WatchReturns.module.css'

export default function WatchReturns({ arrivals, onSelect }) {
  const [alerts, setAlerts] = useState([])
  useEffect(() => {
    if (arrivals.length) setAlerts(old => [...arrivals, ...old.filter(a => !arrivals.some(b => b.icao === a.icao))].slice(0, 4))
  }, [arrivals])

  if (!alerts.length) return null
  return (
    <aside role="status" className={styles.alert}>
      Back in range
      {alerts.map(({ icao, label }) => (
        <button key={icao} onClick={() => { setAlerts(old => old.filter(a => a.icao !== icao)); onSelect(icao) }}>{label}</button>
      ))}
      <button aria-label="Dismiss watchlist alerts" onClick={() => setAlerts([])}>×</button>
    </aside>
  )
}
