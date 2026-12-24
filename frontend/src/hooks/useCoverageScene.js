import { useCallback, useEffect, useState } from 'react'
import * as THREE from 'three'
import { coverageOutline, coverageViewCamera, nearestCoverageLine, nearestCoveragePoint, setCoveragePreset } from '../utils/coverageScene'
import { callsignAt, pathLine } from '../utils/coverageTracks'
import { isMlatPosition } from '../utils/category'
import { formatSignalDbfs } from '../utils/signal'

// selection is { icao } for a live aircraft, with { place, name, type } as well for a recorded position.
function describe(selection, aircraft) {
  if (!selection) return ''
  const { icao, place, name, type } = selection
  const ac = icao && aircraft.find(a => a.icao === icao)
  if (!place && !ac) return ''
  const [bearing, range, altitude, mlat] = place ?? [ac.bearing_deg, ac.range_nm, ac.altitude, isMlatPosition(ac)]
  return [
    icao && 'Show aircraft: ' + (name || ac?.callsign || icao), type || ac?.type_code,
    altitude != null && Math.round(altitude).toLocaleString() + ' ft',
    bearing != null && bearing.toFixed(1) + '°',
    range != null && range.toFixed(1) + ' nm',
    mlat != null && (mlat ? 'MLAT' : 'ADS-B'),
    !place && ac.last_pos_age != null && Math.round(ac.last_pos_age) + ' s ago',
    !place && ac.signal != null && formatSignalDbfs(ac.signal),
  ].filter(Boolean).join(' · ')
}

export default function useCoverageScene(sceneRef, mountRef, aircraft, envelope, sceneVersion, onSelectIcao) {
  const [selection, setSelection] = useState(null)
  const preset = useCallback(name => {
    if (sceneRef.current) setCoveragePreset(sceneRef.current, name)
  }, [sceneRef])

  useEffect(() => {
    const ref = sceneRef.current
    const container = mountRef.current
    if (!ref || !container) return
    const { camera, renderer, controls } = ref
    ref.viewCamera = () => {
      const view = coverageViewCamera(camera, controls, ref.topCamera)
      if (view === camera) ref.topCamera = null
      return view
    }
    const observer = new ResizeObserver(() => {
      const w = container.clientWidth, h = container.clientHeight
      if (!w || !h) return
      camera.aspect = w / h
      camera.updateProjectionMatrix()
      renderer.setSize(w, h)
      ref.invalidate?.()
    })
    observer.observe(container)
    return () => {
      observer.disconnect()
      delete ref.viewCamera
      delete ref.topCamera
    }
  }, [sceneRef, mountRef])

  useEffect(() => {
    const ref = sceneRef.current
    if (!ref) return
    const objects = []
    const add = (kind, vertices, material) => {
      const object = new kind(new THREE.BufferGeometry().setFromPoints(vertices), material)
      object.renderOrder = 2
      ref.scene.add(object)
      objects.push(object)
    }
    const overlay = { depthWrite: false, depthTest: false, transparent: true, color: 0x5eead4 }
    add(THREE.Points, [new THREE.Vector3()], new THREE.PointsMaterial({
      ...overlay, color: 0xffd166, size: 8, sizeAttenuation: false,
    }))
    for (const { points, height, color } of envelope) {
      const { dots, segments } = coverageOutline(points, (bearing, range) => ref.toWorld(bearing, range, height))
      if (dots.length) add(THREE.Points, dots, new THREE.PointsMaterial({ ...overlay, color, size: 4, sizeAttenuation: false }))
      if (segments.length) add(THREE.LineSegments, segments, new THREE.LineBasicMaterial({ ...overlay, color }))
    }
    ref.invalidate?.()
    return () => {
      for (const obj of objects) {
        ref.scene.remove(obj)
        obj.geometry.dispose()
        obj.material.dispose()
      }
      if (sceneRef.current === ref) ref.invalidate?.()
    }
  }, [sceneRef, envelope, sceneVersion])

  useEffect(() => {
    const ref = sceneRef.current
    if (!ref) return
    const canvas = ref.renderer.domElement
    let timer, down
    const clear = () => {
      clearTimeout(timer)
      setSelection(null)
      canvas.style.cursor = ''
    }
    // What is under the pointer: a live aircraft first, then a recorded position, then a flight path.
    const find = event => {
      const rect = canvas.getBoundingClientRect()
      const args = [ref.viewCamera(), rect, event.clientX - rect.left, event.clientY - rect.top]
      const slack = event.pointerType === 'touch' ? 2.5 : 1
      const live = ref.liveDotIcaos?.[nearestCoveragePoint(ref.liveDotsObj, ...args, 7 * slack)]
      if (live) return { icao: live }
      const point = ref.history?.points[nearestCoveragePoint(ref.pointsObj, ...args, 4 * slack)]
      if (point) return { icao: ref.history.aircraft?.[point[9]], place: [point[0], point[1], point[2], point[8]] }
      if (!ref.pathsObj) return null
      const line = pathLine(ref.paths, nearestCoverageLine(ref.pathsObj.geometry.attributes.instanceStart.data.array, ...args, 5 * slack))
      if (!line) return null
      const { track, segment: [[time, bearing, range, altitude, mlat]] } = line
      return { icao: track.icao, place: [bearing, range, altitude, mlat ?? track.mlat],
        name: callsignAt(track, time) || track.icao, type: track.type_code }
    }
    const pick = (event, click) => {
      const found = find(event)
      setSelection(found)
      canvas.style.cursor = found?.icao ? 'pointer' : ''
      if (click && found?.icao) onSelectIcao?.(found.icao)
    }
    const move = event => {
      clearTimeout(timer)
      if (!event.buttons) timer = setTimeout(() => pick(event, false), 90)
    }
    const start = event => {
      clear()
      down = event
    }
    const end = event => {
      if (down && event.button === 0 && Math.hypot(event.clientX - down.clientX, event.clientY - down.clientY) < 4) {
        pick(event, true)
      }
      down = null
    }
    const events = { pointerdown: start, pointerup: end, pointermove: move, pointerleave: clear }
    for (const [name, listener] of Object.entries(events)) canvas.addEventListener(name, listener)
    ref.controls.addEventListener('change', clear)
    return () => {
      clearTimeout(timer)
      ref.controls.removeEventListener('change', clear)
      for (const [name, listener] of Object.entries(events)) canvas.removeEventListener(name, listener)
    }
  }, [sceneRef, onSelectIcao])

  return { preset, hover: describe(selection, aircraft) }
}
