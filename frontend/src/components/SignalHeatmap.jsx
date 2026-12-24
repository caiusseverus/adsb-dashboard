import { useState } from 'react'
import Heatmap from './Heatmap'
import { Panel, useHistory } from './receiver/Panels'
import { ceiling } from '../utils/heatScale'

// The server's bands count down from 0 dBFS, the strongest.
const label = v => (v ? '−' + v : 0) + ' dBFS'

export default function SignalHeatmap() {
  const [hours, setHours] = useState(24)
  const resource = useHistory('/api/history/signal_heatmap?hours=' + hours, 300000)
  const data = resource.data
  return <Panel title="Signal over time" resource={resource} subtitle="Brighter: more aircraft · UTC"
    controls={<select value={hours} aria-label="Signal history" onChange={e => setHours(+e.target.value)}>
      {[6,12,24,48].map(h => <option key={h} value={h}>{h}h</option>)}
    </select>}>
    {data?.cells?.length
      ? <Heatmap name="Signal over time" data={data} hours={hours} top={ceiling(data.max_dbfs_bucket, 10, 30)} band={1} tick={10} label={label} down />
      : <p>No data for this period</p>}
  </Panel>
}
