import styles from './CommBPage.module.css'

export function CommBStats({ items }) {
  return <dl className={styles.stats}>
    {items.map(([name, value]) => <div key={name}><dt>{name}</dt><dd>{value}</dd></div>)}
  </dl>
}
