import { useState } from 'react'

const STEPS = { ArrowDown: 1, ArrowUp: -1, Home: -Infinity, End: Infinity }

/**
 * One Tab stop for a long table: arrow keys, Home and End move between its rows, each with one
 * button. Spread `keys` on the tbody and rowButton(id) on each button. `ids` are the rows
 * in order, `chosen` the one to start from.
 */
export function useRowKeys(ids, chosen) {
  const [last, setLast] = useState(null)
  const stop = [last, chosen, ids[0]].find(id => id != null && ids.includes(id))
  const keys = {
    onKeyDown(event) {
      const step = STEPS[event.key]
      if (step == null) return
      const buttons = [...event.currentTarget.querySelectorAll('button:enabled')]
      const at = buttons.indexOf(event.target)
      if (at < 0) return
      event.preventDefault()
      buttons[Math.min(buttons.length - 1, Math.max(0, at + step))].focus()
    },
  }
  return { keys, rowButton: id => ({ tabIndex: id === stop ? 0 : -1, onFocus: () => setLast(id) }) }
}
