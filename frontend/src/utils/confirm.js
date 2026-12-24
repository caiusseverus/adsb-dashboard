// Questions asked before something that cannot be undone. ConfirmDialog shows them.

let show = null

export function onQuestion(handler) {
  show = handler
  return () => { if (show === handler) show = null }
}

/**
 * Asks, and gives true if the person agrees. `action` is the word on the button that agrees,
 * such as "Delete note"; the other is "Cancel" unless `keep` names it.
 */
export function confirmAction({ title, text, action, keep = 'Cancel' }) {
  if (!show) return Promise.resolve(window.confirm([title, text].filter(Boolean).join('\n\n')))
  return new Promise(resolve => show({ title, text, action, keep, resolve }))
}
