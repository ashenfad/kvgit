// Compare the full listing and native ranges on the same version. This
// module also runs in the browser with a fresh IndexedDB store.
import { Namespaced, Repo } from '../ts/dist/index.js'

export async function prefixQueries(store, size, rounds) {
  const repo = await Repo.open(store, { cacheBytes: 0 })
  const wt = await repo.worktree('main', { create: true })
  const enc = new TextEncoder()
  wt.set('src/a', enc.encode('a'))
  for (let i = 1; i < size; i++) {
    wt.set(`pkg${Math.floor(i / 100)}/module_${i}.ts`, enc.encode(String(i)))
  }
  await wt.commit()

  const samples = {}
  const scan = async (w, p) => (await w.keys()).filter((k) => k.startsWith(p))
  const range = (w, p) => w.keysWithPrefix(p)
  const ns = new Namespaced(wt, 'src')
  const legacy = new Namespaced({ keys: () => wt.keys() }, 'src')

  // Alternate which strategy runs first. Discard the first pair and
  // batch warm reads so even a coarse browser clock can resolve them.
  async function pair(label, trial, full, native, count = 1) {
    let expected
    for (const mode of trial % 2 ? ['range', 'scan'] : ['scan', 'range']) {
      const run = mode === 'scan' ? full : native
      let keys
      const start = performance.now()
      for (let i = 0; i < count; i++) keys = await run()
      const ms = (performance.now() - start) / count
      if (trial >= 0) (samples[`${label}.${mode}`] ??= []).push(ms)
      const result = JSON.stringify(keys)
      if (expected !== undefined && expected !== result) throw new Error(`mismatch in ${label}`)
      expected = result
    }
  }

  await wt.keysWithPrefix('src/')
  for (let i = -1; i < rounds; i++) {
    const a = await repo.worktree('main')
    const b = await repo.worktree('main')
    await pair('first', i, () => scan(a, 'src/'), () => range(b, 'src/'))
    await pair('warm', i, () => scan(wt, 'src/'), () => range(wt, 'src/'), 10)
    if (size >= 200) {
      await pair('warm100', i, () => scan(wt, 'pkg1/'), () => range(wt, 'pkg1/'), 10)
    }
    await pair('namespace', i, () => legacy.keys(), () => ns.keys(), 10)
    await wt.delete('src/a')
    wt.set('src/b', enc.encode(String(i)))
    await pair('pending', i, () => scan(wt, 'src/'), () => range(wt, 'src/'), 10)
    await wt.commit()
    await pair('after', i, () => scan(wt, 'src/'), () => range(wt, 'src/'), 10)
    await wt.delete('src/b')
    wt.set('src/a', enc.encode('a'))
    await wt.commit()
  }
  return samples
}
