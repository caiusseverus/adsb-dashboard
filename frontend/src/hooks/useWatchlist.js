import { useCallback, useEffect, useMemo, useState } from 'react'

const url = '/api/notify/watchlist'

// Share the same list, range limits and notification channels as Settings.
export function useWatchlist(tab, detailOpen) {
  const [entries, setEntries] = useState(null)
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  const [saveError, setSaveError] = useState('')
  const [revision, setRevision] = useState(0)
  const reload = useCallback(() => { setSaveError(''); setRevision(n => n + 1) }, [])
  const editingElsewhere = tab === 'settings' || detailOpen
  const inSightings = tab === 'sightings'

  useEffect(() => {
    if (editingElsewhere || busy) return
    const ctrl = new AbortController()
    fetch(url, { signal: ctrl.signal })
      .then(r => {
        if (!r.ok) throw new Error()
        return r.json()
      })
      .then(list => {
        if (ctrl.signal.aborted) return
        setEntries(list)
        setError('')
      })
      .catch(() => {
        if (ctrl.signal.aborted) return
        setEntries(null)
        setError('Could not load the watchlist.')
      })
    return () => ctrl.abort()
  }, [revision, editingElsewhere, inSightings, busy])

  const watchlist = useMemo(() => entries?.map(e => e.icao.toUpperCase()) ?? null, [entries])

  async function onToggleWatch(value) {
    if (!watchlist || busy) return
    const icao = value.toUpperCase()
    const removing = watchlist.includes(icao)
    setSaveError('')
    setBusy(true)
    try {
      const response = await fetch(url + '/' + encodeURIComponent(icao), {
        method: removing ? 'DELETE' : 'POST',
      })
      if (!response.ok) throw new Error()
      setEntries(current => removing
        ? current.filter(item => item.icao.toUpperCase() !== icao)
        : [...current, { icao, max_range_nm: null }])
    } catch {
      setSaveError('Could not update the watchlist. Please try again.')
    } finally {
      setBusy(false)
    }
  }

  return { entries, watchlist, watchBusy: busy, onToggleWatch, error: error || saveError, reload }
}
