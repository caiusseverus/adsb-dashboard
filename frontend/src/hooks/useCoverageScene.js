import { useCallback, useEffect, useState } from 'react'
import * as THREE from 'three'
import { coverageOutline, coverageViewCamera, nearestCoveragePoint, setCoveragePreset } from '../utils/coverageScene'
import { isMlatPosition } from '../utils/coverageFilters'
import { formatSignalDbfs } from '../utils/signal'

function describePoint(selection, aircraft) {
  if (!selection) return ''
  const { icao, point } = selection
  const ac = icao && aircraft.find(a => a.icao === icao)
  if (!point && !ac) return ''
  const [bearing, range, altitude] = point ?? [ac.bearing_deg, ac.range_nm, ac.altitude]
  const mlat = point ? point[8] : isMlatPosition(ac)
  return [
    point ? 'History' : icao, ac?.callsign, ac?.type_code,
    altitude != null && Math.round(altitude).toLocaleString() + ' ft',
    bearing != null && bearing.toFixed(1) + '°',
    range != null && range.toFixed(1) + ' nm',
    mlat != null && (mlat ? 'MLAT' : 'ADS-B'),
    ac?.last_pos_age != null && Math.round(ac.last_pos_age) + 's ago',
    ac?.signal != null && formatSignalDbfs(ac.signal),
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
    }
    const pick = (event, click) => {
      const rect = canvas.getBoundingClientRect()
      const args = [ref.viewCamera(), rect, event.clientX - rect.left, event.clientY - rect.top]
      const liveIndex = nearestCoveragePoint(ref.liveDotsObj, ...args, 7)
      const icao = ref.liveDotIcaos?.[liveIndex]
      if (icao) {
        setSelection({ icao })
        if (click) onSelectIcao?.(icao)
        return
      }
      const index = nearestCoveragePoint(ref.pointsObj, ...args, 4)
      const point = ref.historyPoints?.[index]
      setSelection(point ? { point } : null)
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

  return { preset, hover: describePoint(selection, aircraft) }
}
