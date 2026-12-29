import { useEffect, useMemo, useState } from 'react'
import L from 'leaflet'
import { useRadarFloor } from '../hooks/useHorizons'
import { useRadarTracks } from '../hooks/useRadarTracks'
import { floorKey } from '../utils/mapBeams'
import { FLOOR_BANDS, floorAt, floorPixels, floorText } from '../utils/radarFloor'
import styles from './MapBeams.module.css'

/**
 * The lowest altitude in clear sight of four located radars, shaded on a Leaflet map. It draws on the map itself; what it returns is its part of the legend.
 */
export default function MapFloor({ map, receiver }) {
  const { radars, failed } = useRadarTracks()
  const places = useMemo(() => floorKey(radars, receiver), [radars, receiver])
  const { floor, left, waiting, error, off } = useRadarFloor(places)
  const [place, setPlace] = useState(null) // the one pointed at
  const here = floor && place && floorText(floorAt(floor, place.lat, place.lng), floor.radars)

  useEffect(() => {
    if (!map || !floor) return
    const pane = map.getPane('floor') ?? map.createPane('floor')
    pane.style.zIndex = 340 // over the tiles, under the beams
    pane.style.pointerEvents = 'none'
    const { rows } = floor
    const canvas = document.createElement('canvas')
    canvas.width = canvas.height = rows.length
    canvas.getContext('2d').putImageData(new ImageData(floorPixels(rows, floor.step_ft), rows.length), 0, 0)
    const image = L.imageOverlay(canvas.toDataURL(), [[floor.south, floor.west], [floor.north, floor.east]],
      { pane: 'floor', className: styles.cells }).addTo(map)
    return () => { image.remove() }
  }, [map, floor])

  useEffect(() => {
    if (!map) return
    const read = event => setPlace(event.latlng)
    const leave = () => setPlace(null)
    map.on('mousemove click', read).on('mouseout', leave)
    return () => { map.off('mousemove click', read).off('mouseout', leave) }
  }, [map])

  const radarsLeft = `${left} ${left === 1 ? 'radar' : 'radars'}`
  const said = off ? 'The radar floor needs terrain, which is switched off in Settings.'
    : error ? 'The radar floor could not be read. Trying again.'
      : !floor ? failed ? 'The radar list could not be read.' : 'Loading the radar floor…'
        : left > waiting ? `Working out lines of sight: ${radarsLeft} left. The floor comes down as they are added.`
          : left ? `Waiting for elevation data for ${radarsLeft}. The floor may be lower.` : null

  return (
    <span className={styles.legend}>
      {!off && <span className={styles.key} title="The lowest altitude, above sea level, at which hills and the Earth’s curve leave a clear line to four located radars, about as many as it takes to locate an aircraft well.">
        Lowest altitude in sight of 4 radars, ft:
        {FLOOR_BANDS.map(band => <span key={band.label} className={styles.band}><i style={{ background: band.colour }} />{band.upToFt === Infinity ? '' : '≤'}{band.label}</span>)}
      </span>}
      {floor && <span className={styles.here}>{here ?? 'Point at or tap the map for a place'}</span>}
      {!off && <span>Rough · Above it four radars are likely to be in contact with an aircraft, not certain · It does not say whether aircraft are heard here</span>}
      {said && <span role="status">{said}</span>}
    </span>
  )
}
