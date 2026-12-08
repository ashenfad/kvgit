// Run: (cd ts && pnpm build) && node bench/gc/run.mjs [scale]
// Builds the store in memory, then times three sweeps and counts store calls.
import { Memory } from '../../ts/dist/backends/memory.js'
import { Repo } from '../../ts/dist/index.js'
import { build, Counting, DEFAULT_SHAPE, summarize } from './gcbench.mjs'

const scale = Number(process.argv[2] ?? 1)
const shape = Object.fromEntries(Object.entries(DEFAULT_SHAPE).map(([k, v]) => [k, k === 'commitsPerTurn' ? v : Math.max(1, Math.round(v * scale))]))
const kv = new Counting(new Memory())
const { commits } = await build(kv, shape)
console.log(`built ${commits} commits`)
const repo = await Repo.open(kv, { codec: 'bytes' })
async function sweep(label, before) {
  if (before) await before()
  kv.log = []
  kv.on = true
  const t = performance.now()
  const removed = await repo.gc({ minAge: 3600 })
  const ms = performance.now() - t
  kv.on = false
  const s = summarize(kv.log)
  console.log(`\n== ${label}: ${ms.toFixed(0)} ms, removed ${removed} commits, ${s.rounds} store calls`)
  for (const [k, v] of s.byKey.slice(0, 8)) console.log(`  ${k.padEnd(34)} calls ${String(v.calls).padStart(6)}  keys ${String(v.keys).padStart(8)}  ${(v.bytes / 1e6).toFixed(1)} MB`)
}
await sweep('nothing to take')
await sweep('delete one ordinary session and its delegates', async () => { for (const b of await repo.branches.list()) if (b === 's-001' || b.startsWith('s-001.')) await repo.branches.delete(b) })
await sweep('delete the deep session', () => repo.branches.delete('s-deep'))
