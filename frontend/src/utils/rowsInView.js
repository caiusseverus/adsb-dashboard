const SPARE = 15
const STEP = 20

/** How many rows of a scrolled list to draw, from the first to somewhat below the visible part.
 *
 * Rows above the view stay, so what is on the screen never moves because of a wrong guess at
 * their height. Counted in steps, so that scrolling a little changes nothing.
 */
export function rowsInView(scrollTop, viewHeight, rowHeight) {
  if (!(rowHeight > 0)) return 2 * STEP
  return Math.ceil(((scrollTop + viewHeight) / rowHeight + SPARE) / STEP) * STEP
}
