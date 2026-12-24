import test from 'node:test'
import assert from 'node:assert/strict'
import * as THREE from 'three'
import { OrbitControls } from 'three/examples/jsm/controls/OrbitControls.js'
import { coverageOutline, coverageViewCamera, nearestCoverageLine, nearestCoveragePoint, setCoveragePreset } from './coverageScene.js'

function scene() {
  const camera = new THREE.PerspectiveCamera(50, 0.6, 0.1, 5000)
  camera.position.set(0, 90, 260)
  const controls = new OrbitControls(camera)
  controls.enableDamping = true
  const geometry = new THREE.BufferGeometry().setFromPoints([
    new THREE.Vector3(0, 0, 0), new THREE.Vector3(300, 20, 100),
  ])
  const pointsObj = new THREE.Points(geometry)
  return { camera, controls, pointsObj }
}

test('sector outline keeps north closure and respects missing sectors', () => {
  const project = (bearing, range, altitude) => [bearing, range, altitude]
  const outline = coverageOutline([[0, 10], null, [20, 15], null, [350, 25]], project)
  assert.equal(outline.dots.length, 3)
  assert.deepEqual(outline.segments.map(p => p.x), [350, 0])
  assert.equal(coverageOutline([null, [10, 20], null], project).segments.length, 0)
})

test('top view is orthographic, matches zoom and exits on tilt', () => {
  const ref = scene()
  const { camera, controls } = ref
  setCoveragePreset(ref, 'Top')
  const top = coverageViewCamera(camera, controls, ref.topCamera)
  assert.ok(top.isOrthographicCamera)
  assert.ok(top.right > 275)
  const width = top.right
  camera.position.multiplyScalar(0.5)
  controls.update()
  assert.ok(Math.abs(coverageViewCamera(camera, controls, top).right - width / 2) < 1e-6)
  setCoveragePreset(ref, 'Side')
  assert.equal(coverageViewCamera(camera, controls, top), camera)
  assert.ok(controls.enableDamping)
})

test('fit includes receiver and points in portrait, picking skips hidden geometry and unused buffer slots', () => {
  const ref = scene()
  const { camera, pointsObj } = ref
  setCoveragePreset(ref, 'Fit')
  camera.updateMatrixWorld()
  const coords = new THREE.Vector3().project(camera)
  assert.ok(Math.abs(coords.x) <= 1 && Math.abs(coords.y) <= 1)
  const args = [pointsObj, camera, { width: 300, height: 500 }, (1 + coords.x) * 150, (1 - coords.y) * 250, 4]
  assert.equal(nearestCoveragePoint(...args), 0)
  pointsObj.geometry.setDrawRange(1, 1)
  assert.equal(nearestCoveragePoint(...args), -1)
  pointsObj.geometry.setDrawRange(0, 2)
  pointsObj.visible = false
  assert.equal(nearestCoveragePoint(...args), -1)
})

test('fit uses only visible replay positions in preallocated buffers', () => {
  const ref = scene()
  ref.replayDotsObj = ref.pointsObj
  ref.pointsObj = null
  ref.replayDotsObj.geometry.attributes.position.setXYZ(0, 10, 0, 0)
  ref.replayDotsObj.geometry.setDrawRange(0, 1)
  setCoveragePreset(ref, 'Fit')
  assert.equal(ref.controls.target.x, 5)
})

test('a line is found along its whole length, never behind the eye', () => {
  const camera = new THREE.PerspectiveCamera(50, 1, 0.1, 5000)
  camera.position.set(0, 0, 100)
  camera.lookAt(0, 0, 0)
  const rect = { width: 200, height: 200 }
  const lines = [-20, 0, 0, 20, 0, 0, -20, 20, 0, 20, 20, 0, -20, 0, 300, 20, 0, 300]
  assert.equal(nearestCoverageLine(lines, camera, rect, 100, 100, 5), 0)
  assert.equal(nearestCoverageLine(lines, camera, rect, 110, 102, 5), 0)
  assert.equal(nearestCoverageLine(lines, camera, rect, 100, 57, 5), 1)
  assert.equal(nearestCoverageLine(lines, camera, rect, 100, 75, 5), -1)
})
