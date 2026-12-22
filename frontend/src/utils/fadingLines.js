import { InstancedBufferAttribute } from 'three'
import { LineMaterial } from 'three/examples/jsm/lines/LineMaterial.js'
import { LineSegments2 } from 'three/examples/jsm/lines/LineSegments2.js'
import { LineSegmentsGeometry } from 'three/examples/jsm/lines/LineSegmentsGeometry.js'

// WebGL draws ordinary lines one pixel wide whatever width is asked for, and
// three.js's wide lines have no opacity per vertex. This adds it. The round
// caps are dropped because see-through caps show as a bead at every join.
function patchShader(shader) {
  const swap = (source, from, to) => {
    if (!source.includes(from)) throw new Error('three.js line shader changed: ' + from)
    return source.replace(from, to)
  }
  shader.vertexShader = swap(shader.vertexShader, 'void main() {',
    `attribute float alphaStart;
    attribute float alphaEnd;
    varying float vAlpha;
    void main() {
      vAlpha = position.y < 0.5 ? alphaStart : alphaEnd;`)
  shader.fragmentShader = swap(swap(shader.fragmentShader, 'void main() {', 'varying float vAlpha;\nvoid main() {'),
    'float alpha = opacity;', 'if (abs(vUv.y) > 1.0) discard;\nfloat alpha = opacity * vAlpha;')
}

// positions and colors hold two xyz/rgb vertices per line; alphaStart and
// alphaEnd hold one value per line. Width is in screen pixels.
export function fadingLines(positions, colors, alphaStart, alphaEnd) {
  const geometry = new LineSegmentsGeometry()
  geometry.setPositions(positions)
  geometry.setColors(colors)
  geometry.setAttribute('alphaStart', new InstancedBufferAttribute(alphaStart, 1))
  geometry.setAttribute('alphaEnd', new InstancedBufferAttribute(alphaEnd, 1))
  const material = new LineMaterial({ vertexColors: true, transparent: true, depthWrite: false })
  material.onBeforeCompile = patchShader
  return new LineSegments2(geometry, material)
}
