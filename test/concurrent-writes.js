const test = require('brittle')
const b4a = require('b4a')
const { create, replicateAndSync, replicate, sync, same, encode, decode } = require('./helpers')

test('three-way fork and merge', async function (t) {
  t.comment('Setup: Create three autobees')
  const auto1 = await create(t)
  const auto2 = await create(t, auto1.key)
  const auto3 = await create(t, auto1.key)

  t.comment('Phase 1: Bootstrap - auto1 writes initial value and adds auto2 and auto3 as writers')
  await auto1.append(encode({ msg: 'initial', from: 1 }))
  await auto1.append(encode({ addWriter: auto2.local.id }))
  await auto1.append(encode({ addWriter: auto3.local.id }))

  t.comment('Phase 2: Sync all nodes to get writer permissions')
  await replicateAndSync(auto1, auto2, auto3)

  t.ok(auto1.writable, 'auto1 is writable')
  t.ok(auto2.writable, 'auto2 is writable')
  t.ok(auto3.writable, 'auto3 is writable')

  t.comment('Phase 3: Create three-way fork - each node writes independently')
  await auto1.append(encode({ msg: 'fork', from: 1 }))
  await auto2.append(encode({ msg: 'fork', from: 2 }))
  await auto3.append(encode({ msg: 'fork', from: 3 }))

  t.comment('Phase 4: Merge - replicate and sync all nodes')
  await replicateAndSync(auto1, auto2, auto3)

  t.comment('Phase 5: Verify all nodes converged to same state')
  t.ok(await same(auto1, auto2), 'auto1 and auto2 have same state')
  t.ok(await same(auto2, auto3), 'auto2 and auto3 have same state')
  t.ok(await same(auto1, auto3), 'auto1 and auto3 have same state')

  t.comment('Phase 6: Verify merge completed - check final state')
  const node = await auto1.view.get(b4a.from('latest'))
  t.ok(node, 'final state exists')

  // The test helper only stores the latest value, so we verify the merge happened
  // by checking that all nodes have the same state and local lengths increased
  t.is(auto1.local.length, 4, 'auto1 wrote 4 entries (initial + 2 addWriter + fork)')
  t.is(auto2.local.length, 1, 'auto2 wrote 1 entry (fork)')
  t.is(auto3.local.length, 1, 'auto3 wrote 1 entry (fork)')
})

// Previously hung with the isLinkingAll fast path disabled: sort() kept deciding a
// non-productive undo for a node linking a lighter entry, and _processBatch requeued it
// forever. Fixed by the addSorted index/undo shared-prefix detection (a reorder that
// reproduces the same positions is a no-op) plus per-node immutable weight witnesses
// (lib/witness.js) removing the stale-weight inputs that caused the repositioning
// disagreements in the first place.
test('sequential fork and merge - multiple rounds', async function (t) {
  t.comment('Setup: Create two autobees')
  const auto1 = await create(t)
  const auto2 = await create(t, auto1.key)

  t.comment('Phase 1: Bootstrap - auto1 adds auto2 as writer')
  await auto1.append(encode({ msg: 'initial', from: 1 }))
  await auto1.append(encode({ addWriter: auto2.local.id }))

  t.comment('Phase 2: Sync to grant writer permissions')
  await replicateAndSync(auto1, auto2)

  t.ok(auto1.writable, 'auto1 is writable')
  t.ok(auto2.writable, 'auto2 is writable')

  t.comment('Phase 3: Round 1 - Fork')
  await auto1.append(encode({ msg: 'round1', from: 1 }))
  await auto2.append(encode({ msg: 'round1', from: 2 }))

  t.comment('Phase 4: Round 1 - Merge')
  await replicateAndSync(auto1, auto2)

  t.ok(await same(auto1, auto2), 'round 1 merge successful')
  const round1Length1 = auto1.local.length
  const round1Length2 = auto2.local.length

  t.comment('Phase 5: Round 2 - Fork again')
  await auto1.append(encode({ msg: 'round2', from: 1 }))
  await auto2.append(encode({ msg: 'round2', from: 2 }))

  t.comment('Phase 6: Round 2 - Merge')
  await replicateAndSync(auto1, auto2)

  t.ok(await same(auto1, auto2), 'round 2 merge successful')

  t.comment('Phase 7: Verify local lengths increased each round')
  t.is(auto1.local.length, round1Length1 + 1, 'auto1 wrote one more entry in round 2')
  t.is(auto2.local.length, round1Length2 + 1, 'auto2 wrote one more entry in round 2')

  t.comment('Phase 8: Round 3 - Fork and merge one more time')
  await auto1.append(encode({ msg: 'round3', from: 1 }))
  await auto2.append(encode({ msg: 'round3', from: 2 }))

  await replicateAndSync(auto1, auto2)

  t.ok(await same(auto1, auto2), 'round 3 merge successful')

  t.comment('Phase 9: Verify final state')
  const node = await auto1.view.get(b4a.from('latest'))
  t.ok(node, 'final state exists')

  // auto1: initial + addWriter + round1 + round2 + round3 = 5 entries
  // auto2: round1 + round2 + round3 = 3 entries
  t.is(auto1.local.length, 5, 'auto1 wrote 5 entries total')
  t.is(auto2.local.length, 3, 'auto2 wrote 3 entries total')
})

test('appends landing while a flush is in flight get their own position', async function (t) {
  const auto = await create(t)

  const lengths = []
  auto.on('appending', function (nodes) {
    for (const node of nodes) lengths.push(node.length)
  })

  const pad = 'x'.repeat(2000)
  const appends = []

  for (let i = 0; i < 400; i++) {
    appends.push(delay(Math.random() * 1000).then(() => auto.append(encode({ i, pad }))))
  }

  await Promise.all(appends)

  t.is(auto.local.length, 400, 'every append landed')
  t.is(new Set(lengths).size, 400, 'each at its own position')
})

function delay(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms))
}

// A reorder undoes nodes and applies them again one apply at a time, and system.heads is
// rewound meanwhile, while view still shows what was undone. An append made in that window
// takes its links from the rewound heads, so it need not follow a node its caller could see.
test('an append made while a node is undone links what the view shows', async function (t) {
  let hold = null
  const apply = (paused) =>
    async function (nodes, view, host) {
      for (const node of nodes) {
        const data = decode(node.value)
        if (data.addWriter) host.addWriter(data.addWriter, { weight: data.weight })
        if (paused && data.msg === 'remote' && hold !== null) await hold(node)

        const joined = await view.get(b4a.from('joined'))
        const w = view.write()
        w.tryPut(b4a.from('saw/' + data.msg), b4a.from(joined ? 'after' : 'before'))
        if (data.msg === 'join') w.tryPut(b4a.from('joined'), b4a.from('1'))
        await w.flush()
      }
    }

  const a = await create(t, { apply: apply(true), fastForward: false })
  const b = await create(t, a.key, { apply: apply(false), fastForward: false })
  const c = await create(t, a.key, { apply: apply(false), fastForward: false })

  await a.append(encode({ msg: 'add-b', addWriter: b.local.id }))
  let stop = replicate(a, b)
  await sync(a, b)
  await stop()

  // b cannot see the join, so its node is concurrent with it and, weighted, sorts first
  await b.append(encode({ msg: 'remote' }))

  await c.append(encode({ msg: 'join', addWriter: c.local.id }), { optimistic: true })
  stop = replicate(a, c)
  await a.wakeup({ key: c.local.key, length: c.local.length })
  await sync(a, c)
  await stop()
  t.ok(await a.view.get(b4a.from('joined')), 'a applied the join and its view shows it')

  // a's apply of b's node, which the reorder puts before the join, waits here
  let paused = null
  const reached = new Promise((resolve) => {
    hold = () => {
      hold = null
      return new Promise((release) => resolve((paused = release)))
    }
  })

  stop = replicate(a, b, c)
  t.teardown(stop)
  await reached

  t.ok(await a.view.get(b4a.from('joined')), 'the view still shows the join mid-reorder')
  const links = a.system.getLinks(a.local.key)
  const appended = a.append(encode({ msg: 'mine' }))
  paused()
  await appended
  await sync(a, b, c)

  t.ok(
    links.some((link) => b4a.equals(link.key, c.local.key)),
    'the append links the join its caller could see'
  )
  for (const auto of [a, b, c]) {
    const saw = await auto.view.get(b4a.from('saw/mine'))
    t.is(b4a.toString(saw.value), 'after', 'and is applied after the join on every device')
  }
})
