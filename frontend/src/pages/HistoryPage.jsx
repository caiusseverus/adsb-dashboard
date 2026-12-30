import { memo, useEffect, useRef, useState } from 'react'
import { Timeline } from '../components/receiver/History'
import { BeforeAfter } from '../components/receiver/BeforeAfter'
import { Guard } from '../components/receiver/Panels'
import receiver from '../components/receiver/Receiver.module.css'
import HourlyHeatmap from '../components/HourlyHeatmap'
import CalendarHeatmap from '../components/CalendarHeatmap'
import TrendChart from '../components/TrendChart'
import DistributionChart from '../components/DistributionChart'
import TrafficProfile from '../components/TrafficProfile'
import { DAY } from '../utils/trafficProfile'
import styles from './HistoryPage.module.css'
import { useUrlValues } from '../hooks/useUrlState'
import { periodOf, wholeNumber } from '../utils/address'

const NO_PERIOD = { start: null, length: null }
const READ = { start: wholeNumber, length: wholeNumber }

function HistoryPage({ onReplay }) {
  const [chosen, setChosen] = useUrlValues(NO_PERIOD, READ)
  const selection = periodOf(chosen.start, chosen.length)
  const onSelect = ({ start, duration }) => setChosen({ start, length: duration })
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
      <div className={receiver.historyTimeline}><Guard name="timelines"><Timeline /></Guard></div>
      <div className={receiver.historyTimeline}><Guard name="before and after a change"><BeforeAfter /></Guard></div>
      <HourlyHeatmap onSelectTime={select} />
      <CalendarHeatmap onSelectTime={select} />
      <TrendChart />
      <DistributionChart kind="altitude" />
      <DistributionChart kind="range" />
    </main>
  )
}

export default memo(HistoryPage)
