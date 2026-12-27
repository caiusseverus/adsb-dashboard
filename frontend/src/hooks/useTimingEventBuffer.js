import { useEffect, useRef, useState } from 'react'

const TIMING_BUFFER_MAX = 60_000
const TIMING_BUFFER_HEADROOM_US = 1_000_000

export function normalizeTimingEvent(ev) {
  const [
    seq,
    arrival_us,
    df,
    msg_len,
    signal_dbfs,
    source_class,
    icao,
    bearing_deg,
    range_nm,
    iid,
    position_age_s,
    altitude_ft,
    ground_speed_kt,
    track_deg,
    vertical_rate_fpm,
    interval_us,
    elevation_deg,
    slant_range_nm,
  ] = ev

  const numericBearing = bearing_deg == null ? null : Number(bearing_deg)
  const numericRange = range_nm == null ? null : Number(range_nm)
  const numericIid = iid == null ? null : Number(iid)

  return {
    seq,
    arrival_us,
    df,
    msg_len,
    signal_dbfs,
    source_class,
    position_age_s: Number.isFinite(position_age_s) ? position_age_s : null,
    altitude_ft: Number.isFinite(altitude_ft) ? altitude_ft : null,
    ground_speed_kt: Number.isFinite(ground_speed_kt) ? ground_speed_kt : null,
    track_deg: Number.isFinite(track_deg) ? track_deg : null,
    vertical_rate_fpm: Number.isFinite(vertical_rate_fpm) ? vertical_rate_fpm : null,
    interval_us: Number.isFinite(interval_us) ? interval_us : null,
    elevation_deg: Number.isFinite(elevation_deg) ? elevation_deg : null,
    slant_range_nm: Number.isFinite(slant_range_nm) ? slant_range_nm : null,
    icao: `${icao ?? ''}`.toUpperCase(),
    bearing_deg: Number.isFinite(numericBearing) ? numericBearing : null,
    range_nm: Number.isFinite(numericRange) ? numericRange : null,
    iid: Number.isInteger(numericIid) ? numericIid : null,
  }
}

export class TimingEventRing {
  constructor(maxEvents = TIMING_BUFFER_MAX) {
    this.capacity = Math.max(1, Math.floor(Number(maxEvents) || TIMING_BUFFER_MAX))
    this.slots = new Array(this.capacity)
    this.head = 0
    this.length = 0
    this.sequences = new Set()
    this.nowUs = 0
    this.epoch = null
    this.snapshotEvents = []
  }

  eventAt(index) {
    return this.slots[(this.head + index) % this.capacity]
  }

  clear() {
    this.slots.fill(undefined)
    this.head = 0
    this.length = 0
    this.sequences.clear()
    this.snapshotEvents = []
  }

  removeOldest() {
    if (this.length === 0) return
    const event = this.slots[this.head]
    this.sequences.delete(event?.seq)
    this.slots[this.head] = undefined
    this.head = (this.head + 1) % this.capacity
    this.length -= 1
    this.snapshotEvents = null
  }

  append(event) {
    if (this.sequences.has(event.seq)) return
    if (this.length === this.capacity) this.removeOldest()
    const index = (this.head + this.length) % this.capacity
    this.slots[index] = event
    this.sequences.add(event.seq)
    this.length += 1
    this.snapshotEvents = null
  }

  toArray() {
    if (this.snapshotEvents == null) {
      this.snapshotEvents = Array.from({ length: this.length }, (_, index) => this.eventAt(index))
    }
    return this.snapshotEvents
  }

  replace(events) {
    this.clear()
    const start = Math.max(0, events.length - this.capacity)
    for (let index = start; index < events.length; index += 1) {
      this.append(events[index])
    }
  }

  prune(cutoffUs) {
    while (this.length > 0 && Number(this.eventAt(0)?.arrival_us ?? 0) < cutoffUs) {
      this.removeOldest()
    }
  }

  ingest(timingPacket, windowUs) {
    if (!timingPacket) return { nowUs: this.nowUs, events: this.toArray() }
    const packetNowUs = Number(timingPacket.now_us ?? 0)
    const epoch = timingPacket.epoch ?? null
    if (epoch !== this.epoch || (epoch == null && packetNowUs < this.nowUs)) {
      this.clear()
    }
    this.epoch = epoch
    this.nowUs = packetNowUs
    const cutoffUs = Math.max(0, this.nowUs - Number(windowUs) - TIMING_BUFFER_HEADROOM_US)
    this.prune(cutoffUs)

    const incomingBySequence = new Map()
    for (const rawEvent of timingPacket.events ?? []) {
      const event = normalizeTimingEvent(rawEvent)
      if (Number(event.arrival_us) >= cutoffUs) incomingBySequence.set(event.seq, event)
    }
    const incoming = [...incomingBySequence.values()]
    if (incoming.length > 0) {
      const lastSeq = this.length > 0 ? Number(this.eventAt(this.length - 1)?.seq) : -Infinity
      const firstIncomingSeq = Number(incoming[0]?.seq ?? -Infinity)
      if (firstIncomingSeq > lastSeq) {
        for (const event of incoming) this.append(event)
      } else {
        const merged = new Map(this.toArray().map(event => [event.seq, event]))
        for (const event of incoming) merged.set(event.seq, event)
        this.replace([...merged.values()].sort((left, right) => Number(left.seq) - Number(right.seq)))
      }
    }

    return { nowUs: this.nowUs, events: this.toArray(), ...timingPacket.cursor }
  }
}

export function selectTimingEventWindow(timingView, windowUs, headroomUs = TIMING_BUFFER_HEADROOM_US) {
  const events = timingView?.events ?? []
  const nowUs = Number(timingView?.nowUs ?? 0)
  const cutoffUs = Math.max(0, nowUs - Number(windowUs) - Number(headroomUs))
  let low = 0
  let high = events.length
  while (low < high) {
    const mid = Math.floor((low + high) / 2)
    if (Number(events[mid]?.arrival_us ?? 0) < cutoffUs) low = mid + 1
    else high = mid
  }
  let upperLow = low
  let upperHigh = events.length
  while (upperLow < upperHigh) {
    const mid = Math.floor((upperLow + upperHigh) / 2)
    if (Number(events[mid]?.arrival_us ?? 0) <= nowUs) upperLow = mid + 1
    else upperHigh = mid
  }
  return { nowUs, events: events.slice(low, upperLow) }
}

export function useTimingEventBuffer(timingPacket, windowUs, maxEvents = TIMING_BUFFER_MAX) {
  const [view, setView] = useState({ nowUs: 0, events: [] })
  const storeRef = useRef(null)
  if (storeRef.current == null || storeRef.current.capacity !== maxEvents) {
    storeRef.current = new TimingEventRing(maxEvents)
  }

  useEffect(() => {
    if (!timingPacket) return
    setView(storeRef.current.ingest(timingPacket, windowUs))
  }, [maxEvents, timingPacket, windowUs])

  return view
}
