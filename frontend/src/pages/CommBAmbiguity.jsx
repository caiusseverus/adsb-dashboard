import { useState } from 'react'
import { candidates, combineBins, replyCounts, share, winningFormats } from '../utils/commbHistory'
import CommBExamples from './CommBExamples'
import { CommBStats } from './CommBShared'
import s from './CommBAmbiguity.module.css'

const fmt = n => n.toLocaleString('en-GB')
const clock = ts => new Date(ts * 1000).toISOString().slice(11, 16)
const period = bin => clock(bin.ts) + '–' + clock(bin.end)
const outcomes = ['Skipped', 'Empty reply', 'No match', 'Tied at top', 'Multiple, one winner', 'One format']
const skips = ['Downlink request outside 0, 4 or 5', 'Nonzero utility message', 'Corrected bits']

function describe(bin) {
  const coverage = fmt(bin.elapsed) + ' of ' + fmt(bin.end - bin.ts) + ' s recorded'
  if (!bin.elapsed) return 'No recording'
  if (!bin.total) return 'No replies · ' + coverage
  return fmt(bin.multiple) + ' of ' + fmt(bin.total) + ' replies fit multiple formats (' +
    share(bin.multiple, bin.total) + ') · ' + fmt(bin.ties) + ' tied · ' + coverage
}

function OverlapChart({ bins, first, last, select, step }) {
  const [hover, setHover] = useState(null)
  const [cursor, setCursor] = useState(0)
  const peak = Math.max(...bins.map(bin => bin.total ? bin.multiple / bin.total * 100 : 0))
  const top = Math.max(1, Math.ceil(peak))
  const filtered = first > 0 || last < bins.length - 1
  const focused = bins[hover] ?? (filtered ? bins[first] : bins.findLast(bin => bin.elapsed)) ?? bins[first]
  // Use bucket boundaries even when today's last bucket is only partly complete.
  const ticks = bins.length < 4 ? [0, bins.length] : [0, 1, 2, 3, 4].map(i => Math.round(i * bins.length / 4))
  return <>
    <h2>How often did more than one format fit a reply?</h2>
    <p>All pairs · Share of accepted replies per {step / 60} min</p>
    <div className={s.key}>
      <span>Multiple formats</span><span>Tied subset</span><span>No recording</span>
    </div>
    <div className={s.plot}>
      <div className={s.axis}><span>{top}%</span><span>{top / 2}%</span><span>0%</span></div>
      <div className={s.bars} onMouseLeave={() => setHover(null)}>
        {bins.map((bin, i) => (
          <button key={bin.ts} type="button" tabIndex={i === Math.min(cursor, bins.length - 1) ? 0 : -1}
            className={s.bar} data-gap={!bin.elapsed || undefined}
            data-selected={filtered && i >= first && i <= last || undefined}
            aria-label={period(bin) + ' UTC · ' + describe(bin)}
            onMouseEnter={() => setHover(i)} onFocus={() => { setCursor(i); setHover(i) }} onBlur={() => setHover(null)}
            onKeyDown={e => {
              if (e.key === 'ArrowLeft') e.currentTarget.previousElementSibling?.focus()
              if (e.key === 'ArrowRight') e.currentTarget.nextElementSibling?.focus()
            }}
            onClick={() => select(i, i)}>
            {bin.total > 0 && <span style={{ height: (10000 * bin.multiple / bin.total / top) + '%' }}>
              {bin.ties > 0 && <i style={{ height: (100 * bin.ties / bin.multiple) + '%' }} />}
            </span>}
          </button>
        ))}
      </div>
      <div className={s.times}>
        {ticks.map(i => <span key={i}>{clock(bins[i]?.ts ?? bins.at(-1).end)}</span>)}
      </div>
    </div>
    <p className={s.readout}><strong>{period(focused)} UTC</strong> · {describe(focused)}</p>
    <div className={s.controls}>
      <label>From <select value={first} onChange={e => select(+e.target.value, Math.max(last, +e.target.value))}>
        {bins.map((bin, i) => <option value={i} key={bin.ts}>{clock(bin.ts)}</option>)}
      </select></label>
      <label>Until <select value={last} onChange={e => select(Math.min(first, +e.target.value), +e.target.value)}>
        {bins.map((bin, i) => <option value={i} key={bin.ts}>{clock(bin.end)}</option>)}
      </select></label>
      <button type="button" disabled={!filtered} onClick={() => select(0, bins.length - 1)}>Reset</button>
    </div>
    <p>Choose a bar or UTC range to filter pairs and breakdown.</p>
    <details>
      <summary>Chart as a table</summary>
      <div className={s.scroll}>
        <table aria-label="Overlapping formats by UTC interval">
          <thead><tr><th>UTC</th><th>Replies</th><th>Multiple</th><th>Tied</th><th>Recorded</th></tr></thead>
          <tbody>{bins.map((bin, i) => <tr key={bin.ts}>
            <td><button type="button" data-kind="text" onClick={() => select(i, i)}>{period(bin)}</button></td>
            <td>{bin.elapsed ? fmt(bin.total) : '—'}</td>
            <td>{bin.elapsed ? fmt(bin.multiple) + ' (' + share(bin.multiple, bin.total) + ')' : '—'}</td>
            <td>{bin.elapsed ? fmt(bin.ties) : '—'}</td>
            <td>{bin.elapsed} s</td>
          </tr>)}</tbody>
        </table>
      </div>
    </details>
  </>
}

function Pairs({ counts, pair, setPair, inspect }) {
  const { pairs, multiple } = counts
  const active = pair ? pairs.find(row => row.id === pair) : pairs[0]
  if (!pairs.length) return <p>No competing formats in this interval.</p>
  return <>
    <table aria-label="Pairs of competing formats">
      <thead><tr><th>BDS pair</th><th>Both positive</th><th>Tied at top</th></tr></thead>
      <tbody>{pairs.map(row => (
        <tr key={row.id} data-active={active === row || undefined}>
          <td><button type="button" aria-pressed={active === row} onClick={() => setPair(row.id)}>
            {candidates[row.a][0]} × {candidates[row.b][0]}
          </button></td>
          <td>{fmt(row.positive)}</td><td>{fmt(row.tied)}</td>
        </tr>
      ))}</tbody>
    </table>
    {active ? <div className={s.detail}>
      <strong>{[active.a, active.b].map(i => candidates[i].join(' ')).join(' × ')}</strong>
      <p>Both formats scored above zero in {share(active.positive, multiple)} of overlapping replies.
        They shared the top score in {fmt(active.tied)} replies.</p>
      <button type="button" aria-haspopup="dialog" onClick={() => inspect(active.id)}>Inspect examples</button>
      <p>Sampled replies are available for up to 10 minutes.</p>
    </div> : <p>The selected pair did not occur in this interval. Choose a row to inspect another pair.</p>}
    <p>A reply fitting three formats counts towards three pairs.</p>
  </>
}

function Breakdown({ counts }) {
  const [wins, setWins] = useState(false)
  const rows = wins
    ? winningFormats.map(([id, label], i) => [id + ' ' + label, counts.wins[i]]).sort((a, b) => b[1] - a[1])
    : outcomes.map((label, i) => [label, counts.outcomes[i]]).reverse()
  if (!wins && counts.missing) rows.push(['Diagnostics missing', counts.missing])
  return <>
    <div className={s.controls}>
      <button type="button" aria-pressed={!wins} onClick={() => setWins(false)}>Outcomes</button>
      <button type="button" aria-pressed={wins} onClick={() => setWins(true)}>Winning registers</button>
    </div>
    <table aria-label={wins ? 'Unique winning registers' : 'Decoder outcomes'}>
      <thead><tr><th>{wins ? 'BDS register' : 'Outcome'}</th><th>Replies</th><th>Share</th></tr></thead>
      <tbody>{rows.map(([label, n]) => (
        <tr key={label}><td>{label}</td><td>{fmt(n)}</td><td>{share(n, counts.total)}</td></tr>
      ))}</tbody>
    </table>
    {!wins && counts.outcomes[0] > 0 && <details>
      <summary>Why replies were skipped</summary>
      <table aria-label="First reason for skipping">
        <tbody>{skips.map((label, i) => <tr key={label}><td>{label}</td><td>{fmt(counts.skips[i])}</td></tr>)}</tbody>
      </table>
    </details>}
    <p>Shares use all {fmt(counts.total)} accepted replies in this interval, including skipped replies.</p>
    {wins && <p>Only unique register winners appear here. Empty replies, skips, ties and unmatched payloads have no winning register.</p>}
    <p>Scores rank plausible formats. They do not measure the probability of a correct decode.</p>
  </>
}

export default function CommBAmbiguity({ data, df, pair, setPair }) {
  const [inspection, setInspection] = useState(null)
  const [range, setRange] = useState(null)
  const bins = data.bins.map(bin => ({ ...bin, ...replyCounts(bin), end: Math.min(bin.ts + data.step, data.end) }))
  if (!bins.length) return null
  // Keep the chosen UTC times when a rolling window advances.
  const first = range ? Math.max(0, bins.findIndex(bin => bin.end > range.start)) : 0
  const last = range && range.end > data.start ? bins.findLastIndex(bin => bin.ts < range.end) : bins.length - 1
  const filtered = first > 0 || last < bins.length - 1
  // Freeze the requested interval so a minute refresh never replaces the open example.
  const inspect = id => setInspection({ pair: id, df, start: bins[first].ts, end: bins[last].end })
  const all = combineBins(bins)
  const counts = filtered ? combineBins(bins.slice(first, last + 1)) : all
  const select = (a, b) => setRange(a === 0 && b === bins.length - 1 ? null : { start: bins[a].ts, end: bins[b].end })
  return <>
    {inspection && <CommBExamples selection={inspection} onClose={() => setInspection(null)} />}
    <CommBStats items={[
      ['Accepted replies', fmt(all.total)], ['Multiple formats', fmt(all.multiple)],
      ['Share with overlap', share(all.multiple, all.total)], ['Tied for first', fmt(all.ties)],
    ]} />
    <div className={s.grid}>
      <section>
        <OverlapChart {...{ bins, first, last, select }} step={data.step} />
        <h2>Which formats competed?</h2>
        {counts.elapsed ? <Pairs {...{ counts, pair, setPair, inspect }} /> : <p>No recording in this interval.</p>}
      </section>
      <section>
        {filtered && <p>{clock(bins[first].ts)}–{clock(bins[last].end)} UTC selected</p>}
        {counts.elapsed ? <Breakdown counts={counts} /> : <p>No recording in this interval.</p>}
      </section>
    </div>
  </>
}
