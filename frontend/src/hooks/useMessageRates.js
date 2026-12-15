import { useEffect, useRef, useState } from 'react'
import { sampleRates } from '../utils/liveTraffic'

export function useMessageRates(aircraft) {
  const history = useRef(new Map())
  const [rates, setRates] = useState(new Map())
  useEffect(() => {
    const next = sampleRates(history.current, aircraft, Date.now())
    history.current = next.samples
    setRates(next.rates)
  }, [aircraft])
  return rates
}
