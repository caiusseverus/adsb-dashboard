import { memo, useEffect, useRef, useState } from 'react'
import HourlyHeatmap from '../components/HourlyHeatmap'
import CalendarHeatmap from '../components/CalendarHeatmap'
import TrendChart from '../components/TrendChart'
import AltHeatmap from '../components/AltHeatmap'
import RangeHeatmap from '../components/RangeHeatmap'
import TrafficProfile from '../components/TrafficProfile'
import { DAY } from '../utils/trafficProfile'
import styles from './HistoryPage.module.css'

function HistoryPage({ selection, onSelect, onReplay }) {
  const top = useRef(null)
  const [now, setNow] = useState(() => Math.floor(Date.now() / 1000))
  useEffect(() => {
    const timer = setInterval(() => setNow(Math.floor(Date.now() / 1000)), 60000)
    return () => clearInterval(timer)
  }, [])
  function select(start, duration) {
    onSelect({ start, duration })
    top.current.scrollIntoView({ block: 'start' })
  }
  return (
    <main className={styles.main}>
      <div ref={top} style={{ scrollMarginTop: 80 }}>
        <TrafficProfile selection={selection ?? { start: Math.floor(now / DAY) * DAY - DAY, duration: DAY }}
          now={now} onSelect={onSelect} onReplay={onReplay} />
      </div>
      <HourlyHeatmap onSelectTime={select} />
      <CalendarHeatmap onSelectTime={select} />
      <TrendChart />
      <AltHeatmap />
      <RangeHeatmap />
    </main>
  )
}

export default memo(HistoryPage)
