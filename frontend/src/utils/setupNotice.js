// What each page lacks until the receiver location is set. Pages in NEEDS_LOCATION have nothing
// to show without it, so the notice takes their place.
const WITHOUT_LOCATION = {
  live: 'Range and bearing are empty.',
  map: 'The map cannot centre on your receiver or show ranges.',
  receiver: 'Charts that use range or bearing are empty.',
  timing: 'Charts by bearing are empty.',
  messagefield: 'Bearing and range are empty.',
  radar: 'Radars cannot be located.',
  localise: 'Aircraft cannot be located.',
}

const NEEDS_LOCATION = {
  sky: 'Sky needs it to place aircraft around you.',
  flow: 'Traffic flow needs it to draw traffic.',
  coverage: 'Coverage needs it to draw flight paths.',
  replay: 'Replay needs it to place aircraft.',
}

const NEEDS_COUNTRY = new Set(['sightings', 'fleet'])

// settings is null until the server has answered: nothing is called missing before then.
export function setupNotice(page, settings) {
  if (!settings) return null
  if (!settings.receiver) {
    const effect = NEEDS_LOCATION[page] ?? WITHOUT_LOCATION[page]
    if (effect) return {
      title: 'Receiver location not set', effect, names: ['RECEIVER_LAT', 'RECEIVER_LON'],
      replacesPage: page in NEEDS_LOCATION,
    }
  }
  if (!settings.homeCountry && NEEDS_COUNTRY.has(page)) return {
    title: 'Home country not set', effect: 'Home and foreign military cannot be told apart.',
    names: ['HOME_COUNTRY'], replacesPage: false,
  }
  return null
}
