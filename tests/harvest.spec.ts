/** The GitHub harvest: scanning every configured repository for ready Issues, starting each once per ready episode as an explicit request. */
import { afterEach, describe, expect, it, vi } from 'vitest'
import { mkdtempSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { Engine, key, type Assessor, type Executor, type Ticket, type Trigger } from '../src/core/index.ts'
import { Commands, commandError } from '../src/infra/commands.ts'
import { HealthBoard } from '../src/infra/health.ts'
import { KV } from '../src/kv.ts'
import { SettingsSchema, settingsPolicy } from '../src/policy.ts'
import { sourceContextOf, type SourceContextDeps } from '../src/app/source-context.ts'
import { Store } from '../src/app/store.ts'
import { HARVEST_HEALTH, harvestRound } from '../src/sources/github-harvest.ts'
import { githubChannel, harvestTrigger, issueTrigger } from '../src/sources/github-trigger.ts'
import { githubKind } from '../src/sources/github.ts'
import { SourceRegistry } from '../src/sources/registry.ts'
import { testDeployment } from './fixtures/deployment.ts'

const WIDGETS = 'acme/widgets', GADGETS = 'acme/gadgets'
const config = (extra: Record<string, unknown> = {}) => ({ repositories: [WIDGETS, GADGETS], cli: '/bin/false', harvest: true, ...extra })
const refused = (status: number, text: string) => commandError({ stderr: `gh: ${text} (HTTP ${status})`, code: 1 })
afterEach(() => { vi.restoreAllMocks() })

function host(listened: string[] = [WIDGETS, GADGETS], extra: Record<string, unknown> = {}, load?: { running: number; queued: number; maxWorkers: number }) {
  const store = new Store(join(mkdtempSync(join(tmpdir(), 'harvest-')), 'db.sqlite'))
  store.saveSettings(SettingsSchema.parse({ policy: { sources: { github: { allowed: [{ id: 'alice' }] } } }, eval: { mode: 'observe' },
    sources: { github: { enabled: true, config: config({ repositories: listened, ...extra }) } } }))
  const board = new HealthBoard()
  const sources = new SourceRegistry(() => store.settings(), board)
  sources.register(githubKind)
  const assessor: Assessor = { request: vi.fn(async () => {}) }
  const executor: Executor = { start: vi.fn(async () => {}), deliver: vi.fn(async () => {}), stop: vi.fn(async () => {}) }
  const engine = new Engine({ repo: store, scope: sources, policy: () => settingsPolicy(store.settings(), sources), assessor, executor,
    outbox: { send: () => {}, status: () => undefined, withdraw: () => {} } })
  const deployment = testDeployment({ repositories: listened })
  const commands = new Commands(() => deployment, {}, new AbortController().signal)
  const receive = vi.fn(async (trigger: Trigger) => { const result = engine.receive(trigger); engine.evaluateDue(); return result })
  const parts: SourceContextDeps = { store, engine, outbox: { send: () => {} }, commands, sources, deployment, ready: Promise.resolve(), configured: () => true, receive, load: () => load }
  const context = sourceContextOf(parts, { kind: 'github', health: ['github', HARVEST_HEALTH] })
  return { ...context, store, engine, sources, commands, receive, deployment, board, health: board.all }
}
/** Routes `gh api` calls of both repositories, recording each path as `owner/name/path`; a missing path answers 404. */
function github(h: ReturnType<typeof host>, routes: Record<string, unknown>, files: Record<string, string> = {}): string[] {
  const reads: string[] = []
  vi.spyOn(Commands.prototype, 'run').mockImplementation(async (_program, args) => {
    const path = args[1]!.replace(/\?.*$/, '').replace(/^repos\//, '')
    reads.push(path)
    // A raw file read, as the ledger's attempt records are read.
    if (args.includes('Accept: application/vnd.github.raw')) { if (!(path in files)) throw refused(404, 'Not Found'); return files[path]! }
    const route = routes[path]
    if (route instanceof Error) throw route
    if (route === undefined) throw refused(404, 'Not Found')
    return JSON.stringify(args.includes('--slurp') ? [route] : route)
  })
  return reads
}
const listed = (...names: string[]) => Object.fromEntries(names.map(name => [`${name}/issues`, []]))
const issue = (repository: string, number: number, labels: string[], extra: Record<string, unknown> = {}) => ({ id: number, number, title: `Issue ${number}`, body: `the body of ${number}`,
  state: 'open', created_at: '2026-09-09T00:00:00Z', html_url: `https://github.com/${repository}/issues/${number}`, user: { login: 'alice', type: 'User' },
  labels: labels.map(name => ({ name })), ...extra })
const routesOf = (h: ReturnType<typeof host>, issues: Record<string, ReturnType<typeof issue>[]>) => Object.fromEntries(Object.entries(issues).map(([name, list]) => [`${name}/issues`, list]))
const state = (h: ReturnType<typeof host>, repository: string, number: number) => h.store.get(KV.github.harvest(repository, number))
const openTicket = (id: string, thread: string): Ticket => ({ id, title: id, decisionId: `d-${id}`, mandate: { strength: 'explicit', policyVersion: '', basis: { via: 'harvest' },
  actor: { source: 'github', id: '' }, scope: '' }, channels: [], assignments: [], inputs: [], undelivered: [], createdAt: '', updatedAt: '', origin: { triggerId: `source-${id}`, triggerIds: [] } })
const subscribe = (h: ReturnType<typeof host>, thread: string, ...tickets: Ticket[]) => {
  h.store.tickets.save(tickets[0]!)
  const existing = h.store.threads.get(thread)
  h.store.threads.save(existing ?? { key: thread, ref: { source: 'github', id: thread.slice('github:'.length) }, createdAt: '', subscriptions: tickets.map(ticket => ticket.id), correlated: [], pending: [], meta: {} })
}
const future = new Date(Date.now() + 3_600_000).toISOString(), past = new Date(Date.now() - 3_600_000).toISOString()

describe('harvest configuration', () => {
  it('is off by default, and harvests only the ready label every 15 minutes apart from the occupied labels', () => {
    expect(githubKind.schema.parse({ repositories: [WIDGETS], cli: 'gh' })).toMatchObject({ harvest: false, harvestMinutes: 15, harvestLabel: 'ready',
      harvestExclude: ['in-progress', 'blocked', 'needs-review', 'accepted'] })
    expect(() => githubKind.schema.parse({ harvestMinutes: 0 })).toThrow()
    expect(githubKind.schema.parse({ harvestLabel: 'do-now', harvestExclude: ['busy'] })).toMatchObject({ harvestLabel: 'do-now', harvestExclude: ['busy'] })
    expect(githubKind.health).toEqual(['github', HARVEST_HEALTH])
  })
  it('reports the harvest as off while its switch is off, and lists nothing', async () => {
    const h = host([WIDGETS], { harvest: false })
    expect(await harvestRound(h)).toEqual({ claimed: 0, waiting: 0 })
    expect(h.health[HARVEST_HEALTH]).toMatchObject({ state: 'paused', code: 'harvestOff' })
    expect(h.receive).not.toHaveBeenCalled()
    h.store.close()
  })
})

describe('the harvest gate', () => {
  const harvest = (overrides: Partial<Trigger> = {}) => ({ ...harvestTrigger(issue(WIDGETS, 7, ['ready']), WIDGETS, 1), ...overrides })
  it('admits a harvest Trigger as an explicit request in observe mode, with no sender, and refuses it once the switch is off', async () => {
    const h = host()
    await h.receive(harvest())
    const candidate = h.engine.candidate(harvestTrigger(issue(WIDGETS, 7, ['ready']), WIDGETS, 1).id)!
    expect(candidate.strength).toBe('explicit')
    expect(h.sources.scope(harvest())).toEqual({ listened: true, observed: false, harvest: true })
    const off = host([WIDGETS], { harvest: false })
    expect(off.sources.scope(harvest())).toEqual({ listened: true, observed: false, harvest: false })
    expect(settingsPolicy(off.store.settings(), off.sources).gate(harvest(), { key: 'github:acme/widgets#7', ref: { source: 'github', id: 'acme/widgets#7' }, createdAt: '', subscriptions: [], correlated: [], pending: [], meta: {} }, []))
      .toEqual({ admissible: false, reason: 'harvest_off' })
    // A Trigger of a repository outside the list is not listened to, harvest or not.
    expect(h.sources.scope({ ...harvest(), meta: { repository: 'acme/other', number: 7, kind: 'issue', harvest: true } })).toEqual({ listened: false, reason: 'repository_not_listened' })
    h.store.close(); off.store.close()
  })
  it('keeps a harvest Mandate while the Source listens and the harvest is on, whatever the accept mode and the sender lists', async () => {
    const h = host()
    const trigger = harvestTrigger(issue(WIDGETS, 7, ['ready']), WIDGETS, 1)
    await h.receive(trigger)
    const decision = h.engine.decide(trigger.id, { kind: 'accept', title: 'Issue 7', scope: 'Issue 7', reason: 'routed', name: 'issue-seven' })
    expect(decision).toMatchObject({ kind: 'accept', strength: 'explicit', mandate: { basis: { via: 'harvest', source: 'github' }, actor: { source: 'github', id: '' } } })
    const mandate = decision.mandate!
    expect(h.store.settings().eval.mode).toBe('observe')
    expect(settingsPolicy(h.store.settings(), h.sources).revalidate(mandate)).toBe(true)
    const under = (source: Record<string, unknown>) => { const settings = SettingsSchema.parse({ ...h.store.settings(), sources: { github: { enabled: true, config: source } } })
      const registry = new SourceRegistry(() => settings); registry.register(githubKind); return settingsPolicy(settings, registry) }
    expect(under(config({ harvest: false })).revalidate(mandate)).toBe(false)
    expect(under(config({ repositories: [GADGETS] })).revalidate(mandate)).toBe(false)
    expect(under(config({ repositories: [WIDGETS, GADGETS] })).revalidate(mandate)).toBe(true)
    // No acknowledgement is queued for it, since no person asked.
    expect(h.store.receipts.waiting()).toEqual([])
    h.store.close()
  })
})

describe('one harvest round', () => {
  it('scans every configured repository, skips pull requests and occupying labels, and sends one Trigger per claimable Issue', async () => {
    const h = host()
    github(h, routesOf(h, { [WIDGETS]: [issue(WIDGETS, 3, ['ready']), issue(WIDGETS, 4, ['ready', 'in-progress']), issue(WIDGETS, 5, [], { pull_request: { url: 'x' } })],
      [GADGETS]: [issue(GADGETS, 3, ['ready', 'blocked']), issue(GADGETS, 9, ['Ready'])] }))
    expect(await harvestRound(h)).toEqual({ claimed: 2, waiting: 0 })
    expect(h.receive.mock.calls.map(([trigger]) => [trigger.meta.repository, trigger.meta.number, trigger.meta.harvest, trigger.human, trigger.actor.id, trigger.channel]))
      .toEqual([[WIDGETS, 3, true, false, '', githubChannel(WIDGETS, 3, `https://github.com/${WIDGETS}/issues/3`)], [GADGETS, 9, true, false, '', githubChannel(GADGETS, 9, `https://github.com/${GADGETS}/issues/9`)]])
    expect(h.receive.mock.calls[0]![0].text).toBe('Issue 3\n\nthe body of 3')
    // Same numbers in two repositories are different Issues.
    expect(new Set(h.receive.mock.calls.map(([trigger]) => trigger.id)).size).toBe(2)
    expect(state(h, WIDGETS, 3)).toMatchObject({ generation: 1, claimable: true, emitted: true })
    expect(state(h, WIDGETS, 4)).toBeUndefined()
    expect(state(h, WIDGETS, 5)).toBeUndefined()
    expect(h.health[HARVEST_HEALTH]).toMatchObject({ state: 'ready', detail: expect.stringContaining('2 claimed, 0 waiting in 2 repositories; next harvest in 15 min') })
    h.store.close()
  })
  it('starts an Issue once per ready episode, however often it is polled, and again once it lost the label and regained it', async () => {
    const h = host()
    const routes = routesOf(h, { [WIDGETS]: [issue(WIDGETS, 3, ['ready'])], [GADGETS]: [] })
    github(h, routes)
    await harvestRound(h); await harvestRound(h)
    expect(h.receive).toHaveBeenCalledTimes(1)
    const first = h.receive.mock.calls[0]![0]
    // An Issue body stored earlier never blocks the harvest: the Trigger ID is its own family.
    expect(first.id).not.toBe(issueTrigger(issue(WIDGETS, 3, ['ready']), WIDGETS, 'agent-bot').id)
    expect(first.id).toBe(key('github-harvest', WIDGETS, '3', '1'))
    routes[`${WIDGETS}/issues`] = [issue(WIDGETS, 3, ['ready', 'needs-review'])]
    await harvestRound(h)
    expect(state(h, WIDGETS, 3)).toMatchObject({ generation: 1, claimable: false, emitted: true })
    expect(h.receive).toHaveBeenCalledTimes(1)
    routes[`${WIDGETS}/issues`] = [issue(WIDGETS, 3, ['ready'])]
    await harvestRound(h)
    expect(h.receive).toHaveBeenCalledTimes(2)
    expect(h.receive.mock.calls[1]![0].id).toBe(key('github-harvest', WIDGETS, '3', '2'))
    expect(state(h, WIDGETS, 3)).toMatchObject({ generation: 2, claimable: true, emitted: true })
    // Closed or unlabeled Issues end their episode too: they drop out of the listing.
    routes[`${WIDGETS}/issues`] = []
    await harvestRound(h)
    expect(state(h, WIDGETS, 3)).toMatchObject({ generation: 2, claimable: false })
    h.store.close()
  })
  it('skips an Issue with a live Ticket on its Thread, in any stage, and claims it once the Ticket ended', async () => {
    const h = host()
    github(h, routesOf(h, { [WIDGETS]: [issue(WIDGETS, 3, ['ready'])], [GADGETS]: [] }))
    const ticket = openTicket('t1', 'github:acme/widgets#3')
    subscribe(h, 'github:acme/widgets#3', ticket)
    await harvestRound(h); await harvestRound(h)
    expect(h.receive).not.toHaveBeenCalled()
    expect(state(h, WIDGETS, 3)).toMatchObject({ generation: 1, claimable: true, emitted: false })
    h.store.tickets.save({ ...ticket, ended: { at: new Date().toISOString(), by: 'executor', outcome: 'completed' } })
    await harvestRound(h)
    expect(h.receive).toHaveBeenCalledTimes(1)
    h.store.close()
  })
  it('skips an Issue whose ledger lease has not expired, and claims one whose lease passed or that has none', async () => {
    const h = host()
    const routes = routesOf(h, { [WIDGETS]: [issue(WIDGETS, 3, ['ready']), issue(WIDGETS, 4, ['ready']), issue(WIDGETS, 5, ['ready'])], [GADGETS]: [] })
    const attempts = (n: number) => `${WIDGETS}/contents/records/issues/${n}/attempts`
    Object.assign(routes, { [attempts(3)]: [{ name: 'att-001.json', type: 'file' }], [attempts(4)]: [{ name: 'att-001.json', type: 'file' }], [attempts(5)]: [] })
    const files: Record<string, string> = { [`${attempts(3)}/att-001.json`]: JSON.stringify({ id: 'att-001', lease_holder: 'baiju-agent', lease_until: future }),
      [`${attempts(4)}/att-001.json`]: JSON.stringify({ id: 'att-001', lease_until: past, ended_reason: 'completed' }) }
    github(h, routes, files)
    expect(await harvestRound(h)).toEqual({ claimed: 2, waiting: 1 })
    expect(h.receive.mock.calls.map(([trigger]) => trigger.meta.number)).toEqual([4, 5])
    expect(state(h, WIDGETS, 3)).toMatchObject({ generation: 1, claimable: true, emitted: false })
    h.store.close()
  })
  it('leaves ready Issues for the next round while no worker slot is free, and claims them in order once one is', async () => {
    const full = host([WIDGETS, GADGETS], {}, { running: 2, queued: 0, maxWorkers: 2 })
    const routes = routesOf(full, { [WIDGETS]: [issue(WIDGETS, 2, ['ready']), issue(WIDGETS, 1, ['ready'])], [GADGETS]: [issue(GADGETS, 8, ['ready'])] })
    github(full, routes)
    expect(await harvestRound(full)).toEqual({ claimed: 0, waiting: 3 })
    expect(full.health[HARVEST_HEALTH]).toMatchObject({ state: 'ready', detail: expect.stringContaining('0 claimed, 3 waiting') })
    full.store.close()
    const h = host([WIDGETS, GADGETS], {}, { running: 1, queued: 0, maxWorkers: 2 })
    github(h, routes)
    // The one free slot goes to the oldest Issue of the first repository; a harvest still waiting for its decision holds its slot.
    expect(await harvestRound(h)).toEqual({ claimed: 1, waiting: 2 })
    expect(h.receive.mock.calls.map(([trigger]) => [trigger.meta.repository, trigger.meta.number])).toEqual([[WIDGETS, 2]])
    expect(state(h, WIDGETS, 1)).toMatchObject({ generation: 1, claimable: true, emitted: false })
    expect(state(h, GADGETS, 8)).toMatchObject({ generation: 1, claimable: true, emitted: false })
    expect(await harvestRound(h)).toEqual({ claimed: 0, waiting: 2 })
    h.store.close()
  })
  it('fails the round once every repository was read when a listing fails, and reports it only after the configured failures', async () => {
    const h = host()
    github(h, { ...routesOf(h, { [GADGETS]: [issue(GADGETS, 9, ['ready'])] }), [`${WIDGETS}/issues`]: refused(502, 'Bad Gateway') })
    await expect(harvestRound(h)).rejects.toThrow('1 harvests failed: acme/widgets: Error: gh: Bad Gateway (HTTP 502)')
    expect(h.receive).toHaveBeenCalledTimes(1)
    // A repository whose listing failed says nothing about its Issues: their episodes stay as they were.
    expect(state(h, WIDGETS, 3)).toBeUndefined()
    h.store.close()
  })
})
