import { useEffect, useId, useState } from 'react'

/**
 * A text filter with suggestions. It applies when a suggestion is picked or Enter is pressed, and
 * clears as soon as it is emptied. Leaving it half typed changes nothing.
 */
export default function FilterField({ label, value, options, onApply, onFocus, className }) {
  const list = useId()
  const [text, setText] = useState(value)
  useEffect(() => setText(value), [value])
  const apply = next => {
    const wanted = next.trim()
    if (wanted !== value) onApply(wanted)
    setText(wanted)
  }
  return <>
    <input className={className} list={list} placeholder={label + '…'} aria-label={label} value={text} onFocus={onFocus}
      onChange={e => {
        // Browsers mark typing with an input type. A picked suggestion has none, or this one.
        const { inputType } = e.nativeEvent
        const picked = !inputType || inputType === 'insertReplacementText'
        if (picked || !e.target.value) apply(e.target.value)
        else setText(e.target.value)
      }}
      onKeyDown={e => { if (e.key === 'Enter') apply(e.target.value) }}
      onBlur={() => setText(value)} />
    <datalist id={list}>{options.map(o => <option key={o} value={o} />)}</datalist>
  </>
}
