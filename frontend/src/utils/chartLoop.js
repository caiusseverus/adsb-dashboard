// One animation loop for all the moving charts on a page. Each used to run its own at the
// screen's full rate, off screen too.

const FRAME_MS = 1000 / 20

const charts = new Set()
let frame = 0
let last = -Infinity

function tick(time) {
  frame = requestAnimationFrame(tick)
  // Allow for frames that come slightly early, or a 60 Hz screen would drop to 15 a second.
  if (time - last < FRAME_MS - 4) return
  last = time
  for (const chart of charts) {
    follow(chart)
    if (chart.visible) chart.draw(time)
  }
}

// The canvas can appear, or be replaced, after the chart has started.
function follow(chart) {
  if (chart.ref.current === chart.canvas) return
  chart.observer.disconnect()
  chart.canvas = chart.ref.current
  chart.visible = true
  if (chart.canvas) chart.observer.observe(chart.canvas)
}

/** Call draw(time) regularly while the canvas is on or near the screen. Returns the function that stops it. */
export function animateChart(ref, draw) {
  const chart = { ref, draw, canvas: null, visible: true }
  chart.observer = new IntersectionObserver(entries => {
    chart.visible = entries[entries.length - 1].isIntersecting
  }, { rootMargin: '100px' })
  charts.add(chart)
  if (charts.size === 1) frame = requestAnimationFrame(tick)
  return () => {
    chart.observer.disconnect()
    charts.delete(chart)
    if (!charts.size) cancelAnimationFrame(frame)
  }
}

/** For a paused chart: draw it once, and again when its size changes. */
export function drawStill(ref, draw) {
  const frame = requestAnimationFrame(draw)
  const resize = new ResizeObserver(() => draw(performance.now()))
  if (ref.current) resize.observe(ref.current)
  return () => {
    cancelAnimationFrame(frame)
    resize.disconnect()
  }
}

export const runChart = (ref, draw, paused) => (paused ? drawStill : animateChart)(ref, draw)
