/**
 * The reason a request was refused, always as text that can be shown.
 *
 * The server sends `detail` as text for its own checks, but as a list of
 * { loc, msg } objects when a field has the wrong type. React cannot draw objects.
 */
export function errorText(body, status) {
  const detail = body?.detail
  if (typeof detail === 'string' && detail) return detail
  if (Array.isArray(detail)) {
    const lines = detail.filter(item => typeof item?.msg === 'string').map(item => {
      const field = Array.isArray(item.loc) ? item.loc.at(-1) : null
      if (typeof field !== 'string' || field === 'body') return item.msg
      const name = field.replaceAll('_', ' ')
      return `${name[0].toUpperCase()}${name.slice(1)}: ${item.msg}`
    })
    if (lines.length) return lines.join('. ')
  }
  return `Server error (${status})`
}

/** Read a refused response and return its reason as text. */
export async function responseError(response) {
  return errorText(await response.json().catch(() => null), response.status)
}
