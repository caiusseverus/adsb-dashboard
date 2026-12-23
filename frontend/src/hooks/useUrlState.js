import { useCallback, useEffect, useMemo, useRef, useSyncExternalStore } from 'react'
import { address, changeAddress, subscribe, textOf, valueOf } from '../utils/address'

/** The page the address names. */
export function useAddressPage() {
  return useSyncExternalStore(subscribe, () => address().page)
}

/** One part of the address as text, or null. */
export function useAddressText(name) {
  return useSyncExternalStore(subscribe, () => address().params.get(name))
}

// Late changes, from a timer or an effect of a page just left, must not reach the next page.
function useChange() {
  const page = useRef(address().page)
  useEffect(() => { page.current = address().page })
  return useCallback(changes => {
    if (address().page === page.current) changeAddress(changes)
  }, [])
}

/**
 * useState, kept in the address under `name`, which must be unique on its page. The initial value
 * is left out of the address. `allowed` lists the values to accept, or is a function that reads
 * one from text; without it any text, or any whole number for a number, is accepted.
 */
export function useUrlState(name, initial, allowed) {
  const change = useChange()
  const text = useAddressText(name)
  const latest = useRef()
  latest.current = { initial, allowed }
  const set = useCallback(next => {
    const { initial, allowed } = latest.current
    const value = typeof next === 'function'
      ? next(valueOf(address().params.get(name), initial, allowed)) : next
    change({ [name]: value === initial ? null : textOf(value) })
  }, [name, change])
  return [valueOf(text, initial, allowed), set]
}

/**
 * The same for several values together. Returns them as one object, the same object until one
 * changes, and a function that changes some of them. `defaults`, `allowed` (by key) and `names`
 * (the name in the address, where it is not the key) must be constants.
 */
export function useUrlValues(defaults, allowed = {}, names = {}) {
  const change = useChange()
  const read = useCallback(() => Object.fromEntries(Object.entries(defaults).map(([key, initial]) =>
    [key, valueOf(address().params.get(names[key] ?? key), initial, allowed[key])])), [defaults, allowed, names])
  const text = useSyncExternalStore(subscribe, () => JSON.stringify(read()))
  const values = useMemo(() => JSON.parse(text), [text])
  const update = useCallback(next => {
    const patch = typeof next === 'function' ? next(read()) : next
    change(Object.fromEntries(Object.entries(patch).map(([key, value]) =>
      [names[key] ?? key, value === defaults[key] ? null : textOf(value)])))
  }, [defaults, names, read, change])
  return [values, update]
}
