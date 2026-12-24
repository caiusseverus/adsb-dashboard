/**
 * Size a canvas for the screen's own pixels, clear it, and return its context. What is drawn on it
 * stays in CSS pixels. The canvas needs its size set by CSS too.
 */
export function prepareCanvas(canvas, width, height) {
  const ratio = window.devicePixelRatio || 1
  canvas.width = Math.round(width * ratio)
  canvas.height = Math.round(height * ratio)
  const ctx = canvas.getContext('2d')
  ctx.setTransform(ratio, 0, 0, ratio, 0, 0)
  return ctx
}
