import { useVisibleHistory } from './Quality'
import { signalWarnings } from '../../utils/signalWarnings'
import s from './Receiver.module.css'

export function SignalWarnings() {
  const { data, error, retry } = useVisibleHistory('/api/history/receiver/warnings')
  const shown = signalWarnings(data)
  // The last answer stays for as long as the next one fails, and says so.
  if (!shown.length && !error) return null
  return <section className={s.warnings} role="status" aria-label="Signal warnings">
    {shown.map(w => <p key={w.kind}><strong className={s.warning}>{w.title}</strong> {w.detail} {w.check}</p>)}
    {shown.some(w => w.compared) && <p className={s.foot}>If you changed something on purpose, add it under “Your notes” below. The comparison then starts again.</p>}
    {error && <p className={s.foot}><span>Could not check for signal warnings. <button onClick={retry}>Retry</button></span></p>}
  </section>
}
