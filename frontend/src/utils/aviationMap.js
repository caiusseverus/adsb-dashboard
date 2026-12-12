import L from 'leaflet'
import { feature } from 'topojson-client'
import atlas from 'world-atlas/countries-50m.json'
// Large airports from the OurAirports snapshot produced by tools/fetch_airports.py.
import airports from './largeAirports.json'
import './aviationMap.css'

export function createAviationMap(map) {
  const pane = map.createPane('aviation')
  pane.style.zIndex = '250'
  pane.style.pointerEvents = 'none'

  const land = L.geoJSON(feature(atlas, atlas.objects.countries), {
    pane: 'aviation',
    interactive: false,
    color: '#43596b',
    weight: 1,
    fillColor: '#1c2934',
    fillOpacity: 1,
    attribution: 'Natural Earth · OurAirports',
  })
  const labels = L.layerGroup()
  const layer = L.layerGroup([land, labels])

  function updateAirports() {
    labels.clearLayers()
    if (map.getZoom() < 6) return
    const bounds = map.getBounds().pad(0.1)
    const occupied = []
    for (const [code, lat, lon] of airports) {
      const position = [lat, lon]
      if (!bounds.contains(position)) continue
      const point = map.latLngToLayerPoint(position)
      if (occupied.some(p => Math.abs(p.x - point.x) < 54 && Math.abs(p.y - point.y) < 20)) continue
      occupied.push(point)
      const label = document.createElement('span')
      label.textContent = code
      L.marker(position, {
        pane: 'aviation', interactive: false, keyboard: false,
        icon: L.divIcon({ className: 'airport-reference', html: label, iconSize: [48, 16], iconAnchor: [3, 8] }),
      }).addTo(labels)
    }
  }

  layer.on('add', () => {
    map.getContainer().classList.add('aviation-map')
    map.on('moveend', updateAirports)
    updateAirports()
  })
  layer.on('remove', () => {
    map.getContainer().classList.remove('aviation-map')
    map.off('moveend', updateAirports)
  })
  return layer
}
