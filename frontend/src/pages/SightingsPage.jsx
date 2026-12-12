import NotableSightings from '../components/NotableSightings'
import styles from './SightingsPage.module.css'

export default function SightingsPage({ onSelectIcao, notableRefreshKey, exploreFilters, watch, onSettings }) {
  return (
    <main className={styles.main}>
      {watch.error && (
        <div role="alert">{watch.error} <button onClick={watch.reload}>Reload watchlist</button></div>
      )}
      <NotableSightings onSelectIcao={onSelectIcao} refreshKey={notableRefreshKey}
        exploreFilters={exploreFilters} watchlist={watch.watchlist}
        watchBusy={watch.watchBusy} onToggleWatch={watch.onToggleWatch} />
      <p className={styles.note}>
        Star aircraft to watch for their return. The watchlist is shared with this receiver.
        {' '}<button onClick={onSettings}>Manage ranges and notifications in Settings</button>
      </p>
    </main>
  )
}
