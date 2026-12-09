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
