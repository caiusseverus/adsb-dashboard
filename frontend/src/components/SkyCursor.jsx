import { useEffect, useRef } from 'react'
import styles from '../pages/SkyView.module.css'

// Update the readout without repainting both live canvases for every pointer pixel.
export default function SkyCursor({ canvas, analysis, maxElev, scale, left, bottom, terrain }) {
  const readout = useRef(null)
  useEffect(() => {
    const plot = canvas.current
    const output = readout.current
    const reset = () => { output.textContent = 'Point at the horizon plot for its figures' }
    function inspect(event) {
      const rect = plot.getBoundingClientRect()
      const az = (event.clientX - rect.left - left) * 360 / (rect.width - left)
      const fraction = 1 - (event.clientY - rect.top) / (rect.height - bottom)
      if (az < 0 || az >= 360 || fraction < 0 || fraction > 1) return reset()
      const normalized = scale === 'sqrt' ? fraction ** 2 : scale === 'log'
        ? Math.expm1(fraction * Math.log1p(Math.E)) / Math.E : fraction
      const x = Math.floor(az / 2) * 2
      const y = Math.min(maxElev - 1, Math.floor(normalized * maxElev))
      const cell = analysis.cells.get(x * 90 + y)
      const parts = [`Az ${x}–${x + 2}°`, `Elev ${y}–${y + 1}°`, `${cell?.count ?? 0} samples`]
      if (cell?.median != null) parts.push(`Median ${cell.median.toFixed(1)} dBFS (${cell.signals.length} readings)`)
      if (terrain) parts.push(`Terrain to 100 nm ${terrain.profiles[3][Math.floor(az)].toFixed(1)}°`)
      output.textContent = parts.join(' · ')
    }
    reset()
    plot.addEventListener('pointermove', inspect)
    plot.addEventListener('pointerleave', reset)
    return () => {
      plot.removeEventListener('pointermove', inspect)
      plot.removeEventListener('pointerleave', reset)
    }
  }, [canvas, analysis, maxElev, scale, left, bottom, terrain])
  return <span className={styles.subtitle} ref={readout} />
}
