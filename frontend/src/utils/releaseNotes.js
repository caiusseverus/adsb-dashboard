// Release notes come from GitHub as Markdown. Only headings, lists, bold and code are shown as such;
// anything else, HTML above all, stays text.

/** [{ kind: 'heading' | 'item' | 'text', parts: [{ text, bold?, code? }] }] */
export function readNotes(notes) {
  const blocks = []
  let open = false   // whether the next line goes on the paragraph above
  for (const raw of String(notes ?? '').replace(/<!--[\s\S]*?-->/g, '').split(/\r?\n/)) {
    const line = raw.trim()
    const heading = /^#{1,6}\s+(.*)$/.exec(line), item = /^[-*+]\s+(.*)$/.exec(line)
    if (!line) open = false
    else if (heading) { blocks.push({ kind: 'heading', text: heading[1] }); open = false }
    else if (item) { blocks.push({ kind: 'item', text: item[1] }); open = true }
    else if (open) blocks.at(-1).text += ' ' + line
    else { blocks.push({ kind: 'text', text: line }); open = true }
  }
  return blocks.map(({ kind, text }) => ({ kind, parts: parts(text) }))
}

function parts(text) {
  return text.replace(/!?\[([^\]]*)\]\([^)]*\)/g, '$1').split(/(\*\*[^*]+\*\*|`[^`]+`)/).filter(Boolean).map(part =>
    /^\*\*[^*]+\*\*$/.test(part) ? { text: part.slice(2, -2), bold: true }
      : /^`[^`]+`$/.test(part) ? { text: part.slice(1, -1), code: true } : { text: part })
}
