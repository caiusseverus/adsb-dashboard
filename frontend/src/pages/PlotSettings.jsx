import { useState } from 'react'
import { metrics } from '../utils/messageMetrics'
import { presets, restorePlot } from '../utils/messagePlot'
import styles from './MessageFieldPage.module.css'

const KEY = 'message-field.presets.v1'

function readPresets() {
  try {
    const list = JSON.parse(localStorage.getItem(KEY))
    if (Array.isArray(list)) return list.filter(p => p?.label && p.settings)
  } catch { /* Local storage may be disabled. */ }
  return []
}

function ScaleControl({ name, metric, group, settings, update }) {
  const { label, unit } = metrics[metric]
  const current = settings[group][metric]
  const [draft, setDraft] = useState(current ?? ['', ''])
  function apply(pair) {
    setDraft(pair)
    const values = pair.map(Number)
    const next = { ...settings[group] }
    if (pair.every(v => v === '')) delete next[metric]
    else if (pair.includes('') || !(values[0] < values[1])) return
    else next[metric] = values
    update({ [group]: next })
  }
  return <div className={styles.controlGroup}>
    <span>{name} · {label} ({unit})</span>
    <div>
      {['Min', 'Max'].map((side, i) => <input key={side} aria-label={name + ' ' + side}
        type="number" step="any" placeholder={side} value={draft[i]}
        onChange={e => apply(draft.map((v, j) => i === j ? e.target.value : v))} />)}
      <button onClick={() => apply(['', ''])}>Auto</button>
    </div>
    {draft.some(v => v !== '') && (draft.includes('') || +draft[0] >= +draft[1]) &&
      <small role="alert">Enter both limits with minimum below maximum to apply</small>}
  </div>
}

export default function PlotSettings({ settings, update, open, valid, defaults }) {
  const [saved, setSaved] = useState(readPresets)
  const [error, setError] = useState('')
  const [revision, setRevision] = useState(0)
  const { x, y, projection, rendering, colour } = settings
  const dots = projection !== 'histogram' && rendering !== 'density'
  const polar = projection === 'polar'
  function store(next) {
    try {
      localStorage.setItem(KEY, JSON.stringify(next))
      setSaved(next)
      setError('')
    } catch {
      setError('Could not save presets in this browser')
    }
  }
  function save() {
    const label = window.prompt('Preset name')?.trim()
    if (!label) return
    if (saved.some(p => p.label === label) && !window.confirm('Replace ' + label + '?')) return
    store([...saved.filter(p => p.label !== label), { label, settings }])
  }
  const scales = [
    ...(!polar ? [['X', x, 'bounds']] : []),
    [polar ? 'Radius' : 'Y', y, 'bounds'],
    ...(dots ? [['Colour', colour, 'colours']] : []),
  ].filter(([, key]) => metrics[key]?.unit)
  return <>
    <div className={styles.presets}>
      <select aria-label="Preset" value="" onChange={e => {
        const index = Number(e.target.value)
        update(index < presets.length ? { ...presets[index].settings, bounds: {}, colours: {}, rendering: 'fade' }
          : restorePlot(saved[index - presets.length].settings, defaults))
        setRevision(n => n + 1)
      }}>
        <option disabled value="">Load preset…</option>
        <optgroup label="Built-in">{presets.map((p, i) => <option key={i} value={i}>{p.label}</option>)}</optgroup>
        {!!saved.length && <optgroup label="Saved">{saved.map((p, i) =>
          <option key={p.label} value={i + presets.length}>{p.label}</option>)}</optgroup>}
      </select>
      <button disabled={!valid} onClick={save}>Save preset</button>
      {error && <span role="alert">{error}</span>}
    </div>
    {open && <div className={styles.limits}>
      {scales.map(([name, key, group]) => <ScaleControl key={[revision, name, key].join('-')}
        name={name} metric={key} group={group} settings={settings} update={update} />)}
      {dots && <>
        <label className={styles.controlGroup}>Dot size · {settings.dotSize} px
          <input type="range" min="1" max="8" step="0.5" value={settings.dotSize}
            onChange={e => update({ dotSize: e.target.valueAsNumber })} />
        </label>
        <label className={styles.controlGroup}>Opacity · {Math.round(settings.opacity * 100)}%
          <input type="range" min="0.05" max="1" step="0.05" value={settings.opacity}
            onChange={e => update({ opacity: e.target.valueAsNumber })} />
        </label>
      </>}
      {saved.map(p => <button key={p.label} onClick={() => {
        if (window.confirm('Delete ' + p.label + '?')) store(saved.filter(item => item !== p))
      }}>Delete {p.label}</button>)}
    </div>}
  </>
}
