/** The tabs, and the views inside each: [page in the address, label]. */
const GROUPS = [
  { label: 'Live', views: [['live', 'Live']] },
  { label: 'Map', views: [['map', 'Map'], ['sky', 'Sky'], ['coverage', 'Coverage'], ['flow', 'Traffic flow'], ['wind', 'Wind']] },
  { label: 'Aircraft', views: [['fleet', 'Fleet'], ['sightings', 'Sightings'], ['events', 'Events']] },
  { label: 'Receiver', views: [['receiver', 'Now'], ['history', 'History'], ['messagefield', 'Message plot'],
    ['commb', 'Comm-B'], ['capabilities', 'Capabilities']] },
  { label: 'Radar', views: [['radar', 'Radars'], ['localise', 'Located aircraft']] },
  { label: 'Settings', views: [['settings', 'Settings'], ['status', 'Status']] },
  { label: 'Debug', debug: true, views: [['timing', 'Timing'],
    ['positionqa', 'Position QA'], ['tools', 'Tools']] },
]

const PAGES = new Map(GROUPS.flatMap(group => group.views.map(([id]) => [id, group])))

export const isDebugPage = page => !!PAGES.get(page)?.debug

/** The page to show for an address. `debug` is null until the server has said. */
export function pageFor(page, debug) {
  return !PAGES.has(page) || (isDebugPage(page) && debug === false) ? 'live' : page
}

/** The tabs to show. Located aircraft has a view while it is switched on, or its page is open. */
export function visibleGroups(page, { debug, localise }) {
  return GROUPS.filter(group => !group.debug || debug || group === PAGES.get(page)).map(group => ({
    ...group,
    active: group === PAGES.get(page),
    views: group.views.filter(([id]) => id !== 'localise' || localise || page === 'localise'),
  }))
}

/** The words on a page's tab, which are also its heading. */
export const pageTitle = page => PAGES.get(page)?.views.find(([id]) => id === page)?.[1] ?? 'Live'
