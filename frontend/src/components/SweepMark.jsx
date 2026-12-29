/** The mark beside the name in the Atlas look: a radar's scope, its beam and an aircraft it has found. */
export default function SweepMark() {
  return (
    <svg width="28" height="28" viewBox="0 0 64 64" fill="none" aria-hidden="true">
      <path d="M51 45A25 25 0 1 1 29 7" stroke="#a5d9dc" strokeWidth="6" strokeLinecap="round" />
      <path d="M30 34 39 5Q55 9 60 26Z" fill="var(--brand)" />
      <circle cx="30" cy="34" r="8" fill="var(--bg)" />
      <circle cx="30" cy="34" r="5.5" fill="var(--text)" />
      <circle cx="16" cy="24" r="4" fill="var(--brand)" />
    </svg>
  )
}
