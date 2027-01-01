const db = v => (Math.round(v * 10) / 10).toFixed(1).replace('-', '−') + ' dBFS'
const pct = v => Math.round(v) + '%'

// What each warning of /api/history/receiver/warnings says: what is wrong, by how much, what to look at.
const TEXT = {
  same: w => ['Signal levels look wrong', pct(w.value) + ' of messages in the last 10 minutes have the same signal level.',
    'Check the receiver and its program.'],
  missing: w => ['Signal levels are missing', pct(w.value) + ' of messages in the last 10 minutes came without a signal level.',
    'Check the receiver and its program.'],
  strong: w => ['Signals too strong', pct(w.value) + ' of messages in the last hour were near the receiver’s maximum.',
    'A lower gain may bring in more distant aircraft.'],
  signal: w => ['Signal weaker than usual', db(w.value) + ' over the last 3 hours. Usual at this time: ' + db(w.usual) + '.',
    'Check the antenna, cable and amplifier.'],
  per_aircraft: w => ['Fewer messages than usual', w.value.toFixed(1) + ' per second from each aircraft over the last 3 hours. Usual at this time: ' + w.usual.toFixed(1) + '.',
    'Check the antenna, cable and gain.'],
  range: w => ['Range shorter than usual', Math.round(w.value) + ' nm over the last 3 hours. Usual at this time: ' + Math.round(w.usual) + ' nm.',
    'Check the antenna and cable.'],
}

/** The warnings to show, in the order they came. A kind this page does not know yet is left out. */
export function signalWarnings(data) {
  return (data?.warnings ?? []).flatMap(w => {
    const text = TEXT[w.kind]?.(w)
    return text ? [{ kind: w.kind, title: text[0], detail: text[1], check: text[2], compared: w.usual != null }] : []
  })
}
