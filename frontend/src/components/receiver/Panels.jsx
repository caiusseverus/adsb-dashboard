import { Component, useEffect, useRef, useState } from 'react'
import { within } from '../../utils/timed'
import s from './Receiver.module.css'

export const fmt = (v, digits = 0, unit = '') => Number.isFinite(v)
  ? v.toLocaleString('en-GB', { maximumFractionDigits: digits }) + unit : '—'
export const utc = ts => new Date(ts * 1000).toISOString().slice(11, 16)
export const palette = ['#54ccbb', '#76afff', '#f1b953', '#c7a0ff', '#ff8e86', '#92a3b4']

// Keep a bounded cache across tab switches. Never re-label data from a previous URL.
const cache = new Map()
export function useHistory(url, interval = 60000) {
  const [result, setResult] = useState(null)
  const [attempt, retry] = useState(0)
  useEffect(() => {
    if (!url) return
    const controller = new AbortController()
    let timer
    async function load() {
      const last = cache.get(url)
      const delay = last?.warming ? 60000 : interval
      const remaining = last ? last.updated + delay - Date.now() : 0
      if (remaining > 0) {
        setResult(last)
        timer = setTimeout(load, remaining)
        return
      }
      if (document.hidden && last) {
        timer = setTimeout(load, 5000)
        return
      }
      let next = interval
      try {
        const [response, data] = await within(120_000, controller.signal, async signal => {
          const response = await fetch(url, { signal })
          if (!response.ok) throw new Error('HTTP ' + response.status)
          return [response, await response.json()]
        })
        if (controller.signal.aborted) return
        if (!data || typeof data !== 'object' || data.detail) throw new Error('Unexpected history response')
        const warming = response.headers.get('X-History-Warming') === 'true'
        const entry = { url, data, updated: Date.now(), warming }
        cache.delete(url)
        if (cache.size >= 20) cache.delete(cache.keys().next().value)
        cache.set(url, entry)
        setResult(entry)
        if (warming) next = 60000
      } catch (e) {
        if (controller.signal.aborted) return
        setResult({ ...last, url, error: e.message })
        next = 30000
      }
      timer = setTimeout(load, next)
    }
    load()
    return () => { controller.abort(); clearTimeout(timer) }
  }, [url, interval, attempt])
  const current = result?.url === url ? result : cache.get(url)
  return { ...current, retry: () => { cache.delete(url); retry(n => n + 1) } }
}

export function Panel({ title, controls, resource, children, subtitle, className }) {
  return <section className={className ? s.panel + ' ' + className : s.panel}>
    <header><h2>{title}</h2><div className={s.controls}>{controls}</div></header>
    {subtitle && <p>{subtitle}</p>}
    {resource?.error && <p role="alert">Could not update. <button onClick={resource.retry}>Retry</button></p>}
    {resource?.warming && <p role="status">Loading older records…</p>}
    {resource && !resource.data
      ? !resource.error && <p className={s.empty}>Loading…</p>
      : Array.isArray(resource?.data) && !resource.data.length
        ? <p className={s.empty}>No data for this period</p> : children}
    {resource?.updated && <footer>Updated {utc(resource.updated / 1000)} UTC</footer>}
  </section>
}

export function Days({ value, set, choices = [7, 14, 30, 90] }) {
  return <select aria-label="History period" value={value} onChange={e => set(+e.target.value)}>
    {choices.map(n => <option key={n} value={n}>{n}d</option>)}
  </select>
}

export class Guard extends Component {
  state = { failed: false }
  static getDerivedStateFromError() { return { failed: true } }
  render() {
    if (this.state.failed) return <section className={s.panel} role="alert">
      Couldn’t display {this.props.name}. <button onClick={() => { cache.clear(); this.setState({ failed: false }) }}>Retry</button>
    </section>
    return this.props.children
  }
}

export function Deferred({ children }) {
  const ref = useRef(null)
  const [visible, show] = useState(false)
  useEffect(() => {
    const observer = new IntersectionObserver(entries => {
      if (entries.some(e => e.isIntersecting)) { show(true); observer.disconnect() }
    }, { rootMargin: '320px' })
    observer.observe(ref.current)
    return () => observer.disconnect()
  }, [])
  return <div ref={ref} className={s.row}>{visible && children}</div>
}
