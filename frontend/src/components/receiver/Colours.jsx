import s from './Receiver.module.css'

export function signalColour(level) {
  return level == null ? '#718093' : 'hsl(' + Math.min(165, Math.max(0, (level + 40) * 4.7)) + ',78%,62%)'
}

export const signalRamp = { stops: [-40, -31, -22, -13, -5].map(signalColour), from: '−40', to: '−5 dBFS' }

/** A colour bar with what its two ends mean. */
export function Ramp({ stops, from, to, children }) {
  return <p className={s.key}><span>{from}</span>
    <i className={s.ramp} style={{ background: 'linear-gradient(to right,' + stops.join(',') + ')' }}/>
    <span>{to}</span>{children}</p>
}

export function Keys({ items }) {
  return <p className={s.key}>{items.map(([colour, name]) =>
    <span key={name}><i style={{ background: colour }}/>{name}</span>)}</p>
}
