import './mapTiles.css'

export const streetTiles = {
  label: 'Street',
  url: 'https://tile.openstreetmap.org/{z}/{x}/{y}.png',
  options: {
    attribution: '&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a> contributors',
    maxZoom: 19,
  },
}

export const darkTiles = {
  ...streetTiles,
  label: 'Dark',
  options: { ...streetTiles.options, className: 'osm-dark-tiles' },
}

export const satelliteTiles = {
  label: 'Satellite',
  url: 'https://server.arcgisonline.com/ArcGIS/rest/services/World_Imagery/MapServer/tile/{z}/{y}/{x}',
  options: {
    attribution: 'Imagery &copy; Esri, Maxar, Earthstar Geographics and the GIS User Community',
    maxZoom: 19,
    maxNativeZoom: 18,
  },
}
