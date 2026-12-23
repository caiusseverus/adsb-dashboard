/**
 * Draws items on a map layer, touching only those whose drawing changed since the last call.
 * items: [{ key, sign, draw }], where sign holds everything the drawing depends on. drawn is a Map
 * kept by the caller between calls; makeGroup gives an empty layer group.
 */
export function drawChanged(layer, drawn, items, makeGroup) {
  const kept = new Set()
  for (const { key, sign, draw } of items) {
    kept.add(key)
    const text = JSON.stringify(sign)
    const old = drawn.get(key)
    if (old?.text === text) continue
    if (old) layer.removeLayer(old.group)
    const group = makeGroup()
    draw(group)
    layer.addLayer(group)
    drawn.set(key, { text, group })
  }
  for (const [key, { group }] of drawn) {
    if (kept.has(key)) continue
    layer.removeLayer(group)
    drawn.delete(key)
  }
}
