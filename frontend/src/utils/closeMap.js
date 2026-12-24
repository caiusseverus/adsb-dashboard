function close(map) {
  // Leaflet ends each zoom from a timer that remove() leaves running; it does nothing with this off.
  map._animatingZoom = false
  map.remove()
}

/**
 * Remove a Leaflet map, also in the middle of a zoom, without an error a moment later.
 *
 * The vector tiles finish a zoom in the next frame and fail if the map has gone by then, so a map
 * whose page has closed goes one frame later. One whose element stays goes now, as the element is
 * about to get a new map.
 */
export function closeMap(map) {
  if (map.getContainer().isConnected) close(map)
  else requestAnimationFrame(() => close(map))
}
