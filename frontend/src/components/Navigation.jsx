import { useEffect, useRef } from 'react'
import { openPage } from '../utils/address'
import { visibleGroups } from '../utils/navigation'
import styles from './Navigation.module.css'

/** Two rows of the header: the tabs, and the views of the open one. */
export default function Navigation({ page, debug, localise }) {
  const groups = visibleGroups(page, { debug, localise })
  const active = groups.find(group => group.active)
  // Each tab goes back to the view last open in it.
  const last = useRef({})
  useEffect(() => { if (active) last.current[active.label] = page }, [active, page])

  function openGroup({ label, views }) {
    const view = views.find(([id]) => id === last.current[label]) ?? views[0]
    if (view[0] !== page) openPage(view[0])
  }

  return <>
    <nav className={styles.groups} aria-label="Dashboard pages">
      {groups.map(group => (
        <button key={group.label} type="button" aria-current={group.active ? 'true' : undefined}
          onClick={() => openGroup(group)}>{group.label}</button>
      ))}
    </nav>
    {active?.views.length > 1 && (
      <nav className={styles.views} aria-label={`${active.label} views`}>
        {active.views.map(([id, label]) => (
          <button key={id} type="button" aria-current={id === page ? 'page' : undefined}
            onClick={() => { if (id !== page) openPage(id) }}>{label}</button>
        ))}
      </nav>
    )}
  </>
}
