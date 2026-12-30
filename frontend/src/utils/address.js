/**
 * The web address holds the page and what is chosen on it, as in #/map?filter=military&icao=407176,
 * so that reload, Back and a copied link all return to the same view.
 *
 * A new page, or an aircraft opened, is a step for Back. A changed filter only rewrites the
 * address. Each page keeps its choices for this browser tab while others are open.
 */

import { confirmAction } from './confirm.js'

// What belongs to one visit to a page, and is not brought back with its filters.
const PASSING = ['icao', 'visit', 'replay', 'replay-length', 'replay-hour', 'focus']
const STORAGE_KEY = 'pages.v1'

export function parseAddress(hash) {
  const [, page, query] = /^#?\/?([^?]*)\??(.*)$/s.exec(hash)
  return { page: page || 'live', params: new URLSearchParams(query) }
}

export function formatAddress({ page, params }) {
  const query = params.toString()
  return '#/' + page + (query && '?' + query)
}

/** null reads as "all" and a flag as 1 or 0. */
export function textOf(value) {
  if (value === null) return 'all'
  return typeof value === 'boolean' ? String(Number(value)) : String(value)
}

/** The value an address gives, or `initial` where it gives none that can be used. */
export function valueOf(text, initial, allowed) {
  if (text == null) return initial
  if (typeof allowed === 'function') return allowed(text) ?? initial
  const choices = allowed ?? (typeof initial === 'boolean' ? [true, false] : null)
  if (choices) {
    const found = choices.find(value => textOf(value) === text)
    return found === undefined ? initial : found
  }
  return typeof initial === 'number' ? wholeNumber(text) ?? initial : text
}

export const wholeNumber = text => /^\d{1,10}$/.test(text) ? Number(text) : undefined
export const icaoAddress = text => /^~?[0-9a-f]{6}$/i.test(text) ? text.toUpperCase() : undefined

/** A period { start, length } in seconds, if the address gives one that has begun; at most a day. */
export function periodOf(start, length, now = Date.now() / 1000) {
  const from = wholeNumber(start ?? ''), seconds = wholeNumber(length ?? '')
  return from >= 1e9 && from <= now && seconds >= 60 && seconds <= 86400 ? { start: from, duration: seconds } : null
}

let current = null
const listeners = new Set()

export function address() {
  return current ??= parseAddress(window.location.hash)
}

function readPages() {
  try { return JSON.parse(sessionStorage.getItem(STORAGE_KEY)) ?? {} } catch { return {} }
}
let pages = null

function show(next) {
  const { page, params } = address()
  if (next.page !== page) {
    const kept = new URLSearchParams(params)
    for (const name of PASSING) kept.delete(name)
    pages = { ...(pages ?? readPages()), [page]: kept.toString() }
    try { sessionStorage.setItem(STORAGE_KEY, JSON.stringify(pages)) } catch { /* Kept in memory only. */ }
  }
  current = next
  for (const listener of listeners) listener()
}

const unsaved = new Set()

/** Asks this before the page is left, while something on it is unsaved. Returns a function that stops asking. */
export function askBeforeLeaving(title) {
  const hold = event => event.preventDefault()
  const entry = { title }
  unsaved.add(entry)
  window.addEventListener('beforeunload', hold)
  return () => {
    unsaved.delete(entry)
    window.removeEventListener('beforeunload', hold)
  }
}

// Whether to go there now. If something would be lost it asks, and calls `go` once the person agrees.
function mayGo(next, go) {
  if (!unsaved.size || next.page === address().page) return true
  const [{ title }] = unsaved
  confirmAction({ title, action: 'Discard', keep: 'Keep editing' }).then(agreed => {
    if (!agreed) return
    unsaved.clear()
    go()
  })
  return false
}

function write(next, step) {
  if (!mayGo(next, () => write(next, step))) return
  const from = formatAddress(address())
  const hash = formatAddress(next)
  if (hash === from) return
  try {
    if (step) window.history.pushState({ from }, '', hash)
    else window.history.replaceState(window.history.state, '', hash)
  } catch { /* Safari refuses after many changes in a short time. The page itself still follows. */ }
  show(next)
}

function follow() {
  const next = parseAddress(window.location.hash)
  if (formatAddress(next) === formatAddress(address())) return
  // The browser is there already. While the person is asked, this page is put back as a step after
  // it, so going is one step back, and leaves Back and Forward as they were.
  if (mayGo(next, () => window.history.back())) show(next)
  else window.history.pushState(null, '', formatAddress(address()))
}

export function subscribe(listener) {
  if (!listeners.size) {
    window.addEventListener('popstate', follow)
    window.addEventListener('hashchange', follow)
  }
  listeners.add(listener)
  return () => {
    listeners.delete(listener)
    if (listeners.size) return
    window.removeEventListener('popstate', follow)
    window.removeEventListener('hashchange', follow)
  }
}

function withChanges(params, changes) {
  const next = new URLSearchParams(params)
  for (const [name, value] of Object.entries(changes)) {
    if (value == null) next.delete(name)
    else next.set(name, textOf(value))
  }
  return next
}

/** Changes parts of the address; null takes one out. */
export function changeAddress(changes, step = false) {
  const { page, params } = address()
  write({ page, params: withChanges(params, changes) }, step)
}

/** Goes to a page with the choices it was left with, and `changes` made to them. */
export function openPage(page, changes = {}) {
  const here = address()
  const kept = page === here.page ? new URLSearchParams(here.params)
    : new URLSearchParams((pages ??= readPages())[page])
  for (const name of PASSING) kept.delete(name)
  write({ page, params: withChanges(kept, changes) }, true)
}

/** Goes to a page with these choices only. */
export function openPageWith(page, choices) {
  write({ page, params: withChanges('', choices) }, true)
}

export function openAircraft(icao, visit = null) {
  changeAddress({ icao, visit }, !address().params.has('icao'))
}

export const closeAircraft = () => close({ icao: null, visit: null })

/** Opens a radar on the radar page, showing every code if `anyCode`. */
export function openRadar(id, anyCode = false) {
  changeAddress({ radar: id, timing: null, ...(anyCode && { code: null }) }, !address().params.has('radar'))
}

export const closeRadar = () => close({ radar: null, timing: null })

function close(changes) {
  const { page, params } = address()
  const next = { page, params: withChanges(params, changes) }
  // Opened from this same view: go back to it, so that Back does not need a second press.
  if (window.history.state?.from === formatAddress(next)) window.history.back()
  else write(next, false)
}
