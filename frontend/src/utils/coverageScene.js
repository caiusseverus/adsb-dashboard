import * as THREE from 'three'

// OrbitControls continues to operate the perspective camera. Match its pan
// and zoom at the target plane, reverting to perspective as soon as it tilts.
export function coverageViewCamera(camera, controls, top) {
  if (!top || !controls.enabled || controls.getPolarAngle() > 0.0001) return camera
  const height = controls.getDistance() * Math.tan(THREE.MathUtils.degToRad(camera.fov / 2))
  top.top = height
  top.bottom = -height
  top.right = height * camera.aspect
  top.left = -top.right
  top.far = camera.far
  top.position.copy(camera.position)
  top.quaternion.copy(camera.quaternion)
  top.updateProjectionMatrix()
  return top
}

export function setCoveragePreset(ref, name) {
  const { camera, controls, pointsObj, pathsObj, liveDotsObj, replayDotsObj } = ref
  const direction = new THREE.Vector3()
  camera.getWorldDirection(direction).negate()
  if (name === 'Top') direction.set(0, 1, 0.00001)
  if (name === 'North') direction.set(0, 0.28, 1)
  if (name === 'Side') direction.set(1, 0.04, 0)

  const bounds = new THREE.Box3().expandByPoint(new THREE.Vector3())
  if (name === 'Fit') {
    const point = new THREE.Vector3()
    // Wide lines keep one shared shape in `position`; their box covers the real ends.
    if (pathsObj?.visible) bounds.union(pathsObj.geometry.boundingBox)
    for (const obj of [pointsObj, liveDotsObj, replayDotsObj]) {
      if (!obj?.visible) continue
      const { attributes: { position }, drawRange } = obj.geometry
      const end = Math.min(position.count, drawRange.start + drawRange.count)
      for (let i = drawRange.start; i < end; i++) {
        bounds.expandByPoint(point.fromBufferAttribute(position, i).applyMatrix4(obj.matrixWorld))
      }
    }
  }
  const sphere = bounds.getBoundingSphere(new THREE.Sphere())
  const top = name === 'Top' || (name === 'Fit' && ref.topCamera != null)
  const halfAngle = THREE.MathUtils.degToRad(camera.fov / 2)
  const narrowAngle = Math.atan(Math.tan(halfAngle) * Math.min(1, camera.aspect))
  const radius = name === 'Fit' && sphere.radius ? Math.max(5, sphere.radius) : 275
  const distance = radius * 1.06 / (top ? Math.tan(narrowAngle) : Math.sin(narrowAngle))

  // Flush any remaining damping so the previous drag cannot rotate a preset.
  const damping = controls.enableDamping
  controls.enableDamping = false
  controls.update()
  controls.maxDistance = Math.max(800, distance * 1.25)
  controls.target.set(0, 0, 0)
  if (name === 'Fit') controls.target.copy(sphere.center)
  camera.position.copy(controls.target).addScaledVector(direction.normalize(), distance)
  controls.update()
  controls.enableDamping = damping
  ref.topCamera = top ? new THREE.OrthographicCamera() : null
  ref.invalidate?.()
}

// A missing sector is an actual gap, including on either side of north.
export function coverageOutline(envelope, toWorld) {
  const vertices = envelope.map(p => p && new THREE.Vector3(...toWorld(p[0], p[1], 0)))
  const segments = []
  vertices.forEach((v, i) => {
    const next = vertices[(i + 1) % vertices.length]
    if (v && next) segments.push(v, next)
  })
  return { dots: vertices.filter(Boolean), segments }
}

// Screen-space tolerance stays constant with zoom. Project once per point
// without allocating intersection objects for dense historical clouds.
export function nearestCoveragePoint(obj, camera, rect, x, y, tolerance) {
  if (!obj?.visible) return -1
  camera.updateMatrixWorld()
  const projection = new THREE.Matrix4().multiplyMatrices(camera.projectionMatrix, camera.matrixWorldInverse)
  projection.multiply(obj.matrixWorld)
  const point = new THREE.Vector3()
  const { attributes: { position }, drawRange } = obj.geometry
  const end = Math.min(position.count, drawRange.start + drawRange.count)
  let best = tolerance ** 2
  let index = -1
  for (let i = drawRange.start; i < end; i++) {
    point.fromBufferAttribute(position, i).applyMatrix4(projection)
    if (point.z < -1 || point.z > 1) continue
    const dx = (point.x + 1) * rect.width / 2 - x
    const dy = (1 - point.y) * rect.height / 2 - y
    const d = dx * dx + dy * dy
    if (d < best) {
      best = d
      index = i
    }
  }
  return index
}
