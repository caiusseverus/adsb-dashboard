import { memo, useEffect, useState } from 'react'
import { RequestState } from '../components/RequestState'
import { useUrlValues } from '../hooks/useUrlState'
import { openPageWith } from '../utils/address'
import { useResource } from '../utils/useResource'
import CommBAmbiguity from './CommBAmbiguity'
import CommBCapabilities from './CommBCapabilities'
import s from './CommBPage.module.css'

const defaults = { range: '1h', df: 'all', day: '', pair: '', bit: '24' }
const allowed = {
  range: ['1h', '6h', '24h'], df: ['all', '20', '21'],
  day: text => /^\d{4}-\d{2}-\d{2}$/.test(text) && Number.isFinite(Date.parse(text)) ? text : '',
  pair: text => /^[0-8]-[0-8]$/.test(text) ? text : '',
  bit: ['none', ...Array.from({ length: 24 }, (_, i) => String(i + 1))],
}
const unavailable = {
  disabled: 'Comm-B collection is switched off in the server settings.',
  summary_only: 'This receiver supplies aircraft summaries. Comm-B collection needs individual Beast messages.',
  unsupported: 'Comm-B collection needs the updated native decoder. Rebuild the decoder and restart the server.',
}
const dateText = ms => new Date(ms).toISOString().slice(0, 10)
const shift = (day, offset) => dateText(Date.parse(day) + offset * 86400000)
const through = ts => new Date(ts * 1000).toISOString().slice(0, 16).replace('T', ' ')

function useHistory(url, live) {
  const [visible, setVisible] = useState(!document.hidden)
  const resource = useResource(url, { pollMs: visible && live ? 60000 : 0 })
  const { retry } = resource
  useEffect(() => {
    const update = () => {
      setVisible(!document.hidden)
      if (!document.hidden && live) retry()
    }
    document.addEventListener('visibilitychange', update)
    return () => document.removeEventListener('visibilitychange', update)
  }, [live, retry])
  return resource
}

function Coverage({ data, live }) {
  const { status, elapsed, partial, missing, overflow, lost_minutes: lost } = data
  const duration = Math.floor(elapsed / 60) + ' min' + (elapsed % 60 ? ' ' + elapsed % 60 + ' s' : '')
  return <div className={s.coverage} role="status">
    {unavailable[status] && <p>{unavailable[status]}</p>}
    {data.through != null
      ? <p>Local Beast · Through {through(data.through)} UTC · {duration} recorded{partial && ' · Partial coverage'}</p>
      : <p>{live && data.available ? 'Waiting for the first saved minute.' : 'No recorded minutes in this period.'}</p>}
    {missing > 0 && <p>Diagnostics were missing for {missing.toLocaleString()} replies.</p>}
    {overflow && <p>The address limit was reached. The census is incomplete.</p>}
    {live && lost > 0 && <p>The writer missed {lost} minutes since startup.</p>}
  </div>
}

function CommBPage({ census }) {
  const [{ day, df, range, bit, pair }, set] = useUrlValues(defaults, allowed)
  const live = !day || day === dateText(Date.now())
  const query = new URLSearchParams()
  if (day) query.set('day', day)
  if (!census) {
    if (!day) query.set('range', range)
    query.set('df', df)
  }
  const url = (census ? '/api/commb/capabilities' : '/api/commb') + (query.size ? '?' + query : '')
  const resource = useHistory(url, live)
  const { data } = resource
  const today = data?.today ?? dateText(Date.now())
  const date = day || today
  const heading = census ? 'Transponder capabilities' : 'Comm-B ambiguity'
  const byDay = census || !!day
  const choose = day => set({ day, pair: '' })
  const hasData = data?.through != null
  return <main className={s.page}>
    <div className={s.top}>
      <h1>{heading}</h1>
      <div className={s.controls}>
        {!census && <>
          <select aria-label="Period" value={day ? 'date' : range}
            onChange={e => e.target.value === 'date' ? choose(today) : set({ day: '', range: e.target.value, pair: '' })}>
            <option value="1h">Last hour</option>
            <option value="6h">Last 6 hours</option>
            <option value="24h">Last 24 hours</option>
            <option value="date">UTC day</option>
          </select>
          <select aria-label="Downlink format" value={df} onChange={e => set({ df: e.target.value, pair: '' })}>
            <option value="all">DF20 + DF21</option><option value="20">DF20</option><option value="21">DF21</option>
          </select>
        </>}
        {byDay && <div className={s.date}>
          <button aria-label="Previous UTC day" disabled={!data || date <= data.earliest} onClick={() => choose(shift(date, -1))}>‹</button>
          <input aria-label="UTC day" type="date" min={data?.earliest} max={today} value={date}
            onChange={e => { if (e.target.validity.valid && e.target.value) choose(e.target.value) }} />
          <button aria-label="Next UTC day" disabled={date >= today} onClick={() => choose(shift(date, 1))}>›</button>
          <button disabled={date === today && !resource.error} onClick={() => choose(census ? '' : today)}>Today</button>
        </div>}
      </div>
    </div>
    <RequestState resource={resource} name={heading} />
    {data && <Coverage data={data} live={live} />}
    {hasData && (census
      ? <CommBCapabilities data={data} bit={bit} setBit={bit => set({ bit })} />
      : <CommBAmbiguity data={data} df={df} pair={pair} setPair={pair => set({ pair })} />)}
    {data && <div className={s.foot}>
      <span>{census ? 'Each address counts once per UTC day. Availability can change during a flight.'
        : 'Only locally accepted replies are included. The decoder infers the register from the reply.'}</span>
      <button data-kind="text" onClick={() => openPageWith(census ? 'commb' : 'capabilities', { day: date })}>
        {census ? 'Comm-B' : 'Capabilities'} for {date} UTC →
      </button>
    </div>}
  </main>
}

// Live aircraft frames in App do not change these minute summaries.
export default memo(CommBPage)
