// ELK, run synchronously, so a markdown-it plugin (which cannot await) can lay out a graph.
//
// elk.bundled.js answers through a fake worker that defers every message with setTimeout(0).
// Construction is run with those callbacks captured and flushed at once, and a layout is handed
// to the worker's dispatcher directly; its answer arrives on onmessage before the call returns.
// beautiful-mermaid uses the same approach (its src/elk-instance.ts). Works in Node and browsers.

import ELK from 'elkjs/lib/elk.bundled.js'

let worker

function init() {
  if (worker) return worker
  const pending = []
  const real = globalThis.setTimeout
  globalThis.setTimeout = (fn, ms, ...args) => (ms === 0 ? (pending.push(fn), 0) : real(fn, ms, ...args))
  let elk
  try {
    elk = new ELK()
  } finally {
    globalThis.setTimeout = real
  }
  for (const fn of pending) fn()
  worker = elk.worker.worker
  return worker
}

/** Lay out an ELK JSON graph and return it with positions. Throws what ELK throws. */
export function layout(graph) {
  const w = init()
  let result, error
  const previous = w.onmessage
  w.onmessage = ({ data }) => {
    if (data.error) error = data.error
    else result = data.data
  }
  try {
    w.dispatcher.saveDispatch({ data: { id: 0, cmd: 'layout', graph, layoutOptions: {}, options: {} } })
  } finally {
    w.onmessage = previous
  }
  if (error) throw new Error(error.message ?? String(error))
  if (!result) throw new Error('elk: no layout returned')
  return result
}
