import test from 'node:test'
import assert from 'node:assert/strict'

const frames = new Map()
let id = 0
const observers = []
globalThis.requestAnimationFrame = callback => { frames.set(++id, callback); return id }
globalThis.cancelAnimationFrame = handle => frames.delete(handle)
globalThis.IntersectionObserver = class {
  constructor(callback) { this.show = visible => callback([{ isIntersecting: visible }]); observers.push(this) }
  observe(canvas) { this.canvas = canvas }
  disconnect() { this.canvas = null }
}
globalThis.ResizeObserver = class {
  constructor(callback) { this.fire = callback; observers.push(this) }
  observe() {}
  disconnect() { this.stopped = true }
}
const { animateChart, runChart } = await import('./chartLoop.js')

let now = 0
function run(ms, step = 1000 / 60) {
  for (const end = now + ms; now < end;) {
    now += step
    const due = [...frames.values()]
    frames.clear()
    due.forEach(callback => callback(now))
  }
}

test('charts share one loop at 20 frames a second and stop with the last one', () => {
  let a = 0
  let b = 0
  const stopA = animateChart({ current: {} }, () => a++)
  const stopB = animateChart({ current: {} }, () => b++)
  assert.equal(frames.size, 1)
  run(1000)
  assert.ok(a >= 19 && a <= 21, `${a} frames`)
  assert.equal(a, b)
  stopA()
  run(500)
  assert.ok(b > a)
  stopB()
  assert.equal(frames.size, 0)
})

test('a chart off the screen is not drawn, and is again when it returns', () => {
  let drawn = 0
  const stop = animateChart({ current: {} }, () => drawn++)
  const observer = observers.at(-1)
  run(100)
  observer.show(false)
  const before = drawn
  run(1000)
  assert.equal(drawn, before)
  observer.show(true)
  run(100)
  assert.ok(drawn > before)
  stop()
})

test('a canvas that appears later is followed', () => {
  const ref = { current: null }
  const stop = animateChart(ref, () => {})
  const observer = observers.at(-1)
  run(100)
  assert.ok(!observer.canvas)
  ref.current = { name: 'late' }
  run(100)
  assert.equal(observer.canvas, ref.current)
  stop()
})

test('a paused chart is drawn once and after a change of size', () => {
  let drawn = 0
  const stop = runChart({ current: {} }, () => drawn++, true)
  run(1000)
  assert.equal(drawn, 1)
  observers.at(-1).fire()
  assert.equal(drawn, 2)
  stop()
  assert.ok(observers.at(-1).stopped)
})
