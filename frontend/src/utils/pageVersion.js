/* global __APP_VERSION__ */
// An open page stays as it was when the server is updated. Once it hears of another version it loads
// the new pages.
let first = null

/** Whether to load the page again. `built` is the version of the page itself, where it has one. */
export function shouldReload({ built, first, server, tried }) {
  if (!server || tried === server) return false   // tried: a reload did not help, so do not go on
  return (!!built && built !== server) || (!!first && first !== server)
}

export function reloadForVersion(server) {
  const built = typeof __APP_VERSION__ === 'string' ? __APP_VERSION__ : ''
  let tried = null
  try { tried = sessionStorage.getItem('reloaded-for') } catch { /* Private mode: the first answer decides. */ }
  if (shouldReload({ built, first, server, tried })) {
    try { sessionStorage.setItem('reloaded-for', server) } catch { return }
    window.location.reload()
  }
  first ??= server
}
