import NotableSightings from '../components/NotableSightings'
import styles from './SightingsPage.module.css'

export default function SightingsPage({ onSelectIcao, notableRefreshKey, watch, onSettings }) {
  return (
    <main className={styles.main}>
      {watch.error && (
        <div role="alert">{watch.error} <button onClick={watch.reload}>Reload watchlist</button></div>
      )}
      <NotableSightings onSelectIcao={onSelectIcao} refreshKey={notableRefreshKey}
        watchlist={watch.watchlist}
        watchBusy={watch.watchBusy} onToggleWatch={watch.onToggleWatch} />
      <p className={styles.note}>
        Starred aircraft trigger an alert when seen.
        {' '}<button onClick={onSettings}>Alert settings</button>
      </p>
    </main>
  )
}
