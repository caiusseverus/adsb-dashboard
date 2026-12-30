import { useCallback, useEffect, useRef, useState } from 'react'
import { within } from '../utils/timed.js'

const API_BASE = import.meta.env?.PROD ? '' : 'http://localhost:8000'
const TIMING_WS_URL = import.meta.env?.PROD
  ? `${window.location.protocol === 'https:' ? 'wss' : 'ws'}://${window.location.host}/ws/timing`
  : 'ws://localhost:8000/ws/timing'

const TIMING_POLL_FALLBACK_MS = 1000
const FALLBACK_TIMEOUT_MS = 5000

export function messageFieldCursor(previous, packet, receivedAtMs = performance.now()) {
  const { epoch, events = [], sampled_out = 0, skipped = 0 } = packet
  const prior = previous?.epoch === epoch ? previous : null
  // A strided batch may end before the server's cursor. Resume after the
  // entire batch, even for an empty heartbeat or a receiver restart.
  const seq = packet.seq ?? events.at(-1)?.[0] ?? prior?.seq ?? 0
  if (prior && epoch && seq < prior.seq) return null

  // A reconnect can overlap HTTP fallback. Only count missing messages in
  // the part of this batch beyond the cursor already received.
  let newSkipped = skipped
  let newSampled = sampled_out
  if (prior && seq - prior.seq < skipped + sampled_out + events.length) {
    const firstNew = events.findIndex(event => event[0] > prior.seq)
    const delivered = firstNew < 0 ? 0 : events.length - firstNew
    const missing = Math.max(0, seq - prior.seq - delivered)
    newSkipped = Math.min(skipped, Math.max(0, (events[0]?.[0] ?? seq + 1) - prior.seq - 1))
    newSampled = Math.min(sampled_out, missing - newSkipped)
  }
  return {
    epoch, seq, receivedAtMs,
    sampledOut: (prior?.sampledOut ?? 0) + newSampled,
    skipped: (prior?.skipped ?? 0) + newSkipped,
  }
}

export function messageFieldResume(cursor) {
  return cursor?.epoch ? `&since_seq=${cursor.seq}&epoch=${encodeURIComponent(cursor.epoch)}` : ''
}

export function useTimingEventStream(options = {}) {
  const { enabled = true, messageField = false, motion = false, iid = null, df11Only = false, debugLabel = null } = options
  const [packet, setPacket] = useState(null)
  const retryRef = useRef(null)
  const pollRef = useRef(null)
  const lastStreamPacketWallRef = useRef(0)
  const sinceSeqRef = useRef(0)
  const cursorRef = useRef(null)
  const activeRef = useRef(true)

  useEffect(() => {
    const onVisibility = () => { activeRef.current = !document.hidden }
    document.addEventListener('visibilitychange', onVisibility)
    return () => document.removeEventListener('visibilitychange', onVisibility)
  }, [])

  const ingestPacket = useCallback((nextPacket) => {
    if (messageField) {
      const cursor = messageFieldCursor(cursorRef.current, nextPacket)
      if (!cursor) return
      cursorRef.current = cursor
      sinceSeqRef.current = cursor.seq
      setPacket({ ...nextPacket, cursor })
      return
    }
    const events = nextPacket?.events ?? []
    if (events.length) {
      const lastSeq = Number(events[events.length - 1]?.[0] ?? 0)
      sinceSeqRef.current = Math.max(sinceSeqRef.current, lastSeq)
    }
    setPacket(nextPacket)
  }, [messageField])

  useEffect(() => {
    if (!enabled) {
      setPacket(null)
      return
    }
    sinceSeqRef.current = 0
    cursorRef.current = null
    lastStreamPacketWallRef.current = 0
    let ws
    let closed = false
    let streamRevision = 0
    let fallbackInFlight = false
    const stopped = new AbortController()
    const params = new URLSearchParams()
    if (messageField) params.set('message_field', '1')
    if (messageField && motion) params.set('motion', '1')
    if (iid != null) params.set('iid', String(iid))
    if (df11Only) params.set('df11_only', '1')
    const query = params.toString()
    const wsUrl = query ? `${TIMING_WS_URL}?${query}` : TIMING_WS_URL
    const apiUrl = `${API_BASE}/api/timing/events?${query}`

    const pollOnce = () => {
      if (closed || !activeRef.current || fallbackInFlight) return
      fallbackInFlight = true
      const streamRevisionAtRequest = streamRevision
      const resume = messageFieldResume(cursorRef.current) || `${query ? '&' : ''}since_seq=${sinceSeqRef.current}`
      within(FALLBACK_TIMEOUT_MS, stopped.signal, signal =>
        fetch(apiUrl + resume, { signal }).then(r => r.ok ? r.json() : null))
        .then(payload => {
          if (payload && !closed && streamRevision === streamRevisionAtRequest) {
            ingestPacket(payload)
          }
        })
        .catch(() => {})
        .finally(() => { fallbackInFlight = false })
    }

    const connect = () => {
      if (closed) return
      ws = new WebSocket(wsUrl + messageFieldResume(cursorRef.current))
      if (typeof window !== 'undefined' && debugLabel) {
        const store = window.__RADAR_PAGE_REQUEST_METRICS__
        if (store) {
          const key = `timing_ws:${debugLabel}`
          const bucket = store.streams?.[key] ?? { opens: 0, closes: 0, messages: 0, heartbeats: 0, lastEvent: null, lastMeta: null }
          bucket.opens += 1
          bucket.lastEvent = 'open'
          bucket.lastMeta = { iid, df11Only }
          store.streams[key] = bucket
        }
      }

      ws.onmessage = event => {
        if (closed) return
        try {
          const nextPacket = JSON.parse(event.data)
          streamRevision += 1
          lastStreamPacketWallRef.current = performance.now()
          if (typeof window !== 'undefined' && debugLabel) {
            const store = window.__RADAR_PAGE_REQUEST_METRICS__
            if (store) {
              const key = `timing_ws:${debugLabel}`
              const bucket = store.streams?.[key] ?? { opens: 0, closes: 0, messages: 0, heartbeats: 0, lastEvent: null, lastMeta: null }
              bucket.messages += 1
              bucket.lastEvent = 'message'
              store.streams[key] = bucket
            }
          }
          ingestPacket(nextPacket)
        } catch {
          // ignore malformed frames
        }
      }

      ws.onclose = () => {
        if (typeof window !== 'undefined' && debugLabel) {
          const store = window.__RADAR_PAGE_REQUEST_METRICS__
          if (store) {
            const key = `timing_ws:${debugLabel}`
            const bucket = store.streams?.[key] ?? { opens: 0, closes: 0, messages: 0, heartbeats: 0, lastEvent: null, lastMeta: null }
            bucket.closes += 1
            bucket.lastEvent = 'close'
            store.streams[key] = bucket
          }
        }
        if (closed) return
        retryRef.current = setTimeout(connect, 1000)
      }

      ws.onerror = () => ws.close()
    }

    pollOnce()
    pollRef.current = setInterval(() => {
      if (closed) return
      if ((messageField && !lastStreamPacketWallRef.current) || performance.now() - lastStreamPacketWallRef.current > 1500) {
        pollOnce()
      }
    }, messageField ? 250 : TIMING_POLL_FALLBACK_MS)

    connect()
    return () => {
      closed = true
      stopped.abort()
      clearTimeout(retryRef.current)
      clearInterval(pollRef.current)
      ws?.close()
    }
  }, [df11Only, enabled, iid, ingestPacket, messageField, motion])

  return packet
}
