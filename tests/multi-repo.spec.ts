/** One GitHub Source listening to several repositories: routing, identity, access, environment, and the schema 12 migration. */
import { afterEach, describe, expect, it, vi } from 'vitest'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { Engine, MemoryRepositories, key, type Assessor, type Executor, type Ticket, type Trigger } from '../src/core/index.ts'
import { acceptedRepository, listenedRepositories } from '../src/app/assessment.ts'
import { ticketEnvironment } from '../src/app/execution-environment.ts'
import { resolveDeployment } from '../src/deployment.ts'
import { KV } from '../src/kv.ts'
import { Commands, commandError } from '../src/infra/commands.ts'
import { HealthBoard } from '../src/infra/health.ts'
import { SETUP_PROBLEMS, SetupError } from '../src/setup.ts'
import { SettingsSchema, settingsPolicy } from '../src/policy.ts'
import { migrateTo12 } from '../src/app/migration.ts'
import { sourceContextOf, type SourceContextDeps } from '../src/app/source-context.ts'
import { Store } from '../src/app/store.ts'
import { feishuKind, feishuTrigger } from '../src/sources/feishu.ts'
import { claimPull, readPull } from '../src/sources/github-pull.ts'
import { commentTrigger, githubAddressOf, githubChannel, githubThreadKey, githubThreadRef, issueTrigger, pullTrigger } from '../src/sources/github-trigger.ts'
import { githubKind, pollRound } from '../src/sources/github.ts'
import { SourceRegistry } from '../src/sources/registry.ts'
import { testDeployment } from './fixtures/deployment.ts'

const WIDGETS = 'acme/widgets', GADGETS = 'acme/gadgets'
const config = (extra: Record<string, unknown> = {}) => ({ repositories: [WIDGETS, GADGETS], cli: '/bin/false', observeComments: true, ...extra })
afterEach(() => { vi.restoreAllMocks() })

function host(listened: string[] = [WIDGETS, GADGETS]) {
  const store = new Store(join(mkdtempSync(join(tmpdir(), 'multi-repo-')), 'db.sqlite'))
  store.saveSettings(SettingsSchema.parse({ policy: { sources: { feishu: { allowed: [{ id: 'ou_alice', name: 'Alice' }] }, github: { allowed: [{ id: 'alice' }] } } },
    eval: { mode: 'auto' }, sources: { feishu: { enabled: true, config: {} }, github: { enabled: true, config: config({ repositories: listened }) } } }))
  const board = new HealthBoard()
  const sources = new SourceRegistry(() => store.settings(), board)
  sources.register(feishuKind); sources.register(githubKind)
  const assessor: Assessor = { request: vi.fn(async () => {}) }
  const executor: Executor = { start: vi.fn(async () => {}), deliver: vi.fn(async () => {}), stop: vi.fn(async () => {}) }
  const engine = new Engine({ repo: store, scope: sources, policy: () => settingsPolicy(store.settings(), sources), assessor, executor,
    outbox: { send: () => {}, status: () => undefined, withdraw: () => {} } })
  const deployment = testDeployment({ repositories: listened })
  const commands = new Commands(() => deployment, {}, new AbortController().signal)
  const receive = vi.fn(async (trigger: Trigger) => { const result = engine.receive(trigger); engine.evaluateDue(); return result })
  const parts: SourceContextDeps = { store, engine, outbox: { send: message => { store.receipts.add(message) } }, commands, sources, deployment,
    ready: Promise.resolve(), configured: () => true, receive }
  return { ...parts, ...sourceContextOf(parts, { kind: 'github', health: ['github'] }), store, engine, sources, commands, receive, deployment, board }
}
/** Routes `gh api` calls of both repositories; records each path as `owner/name/path`. */
function github(h: ReturnType<typeof host>, routes: Record<string, unknown>, notifications: unknown[] = []): string[] {
  const reads: string[] = []
  vi.spyOn(Commands.prototype, 'run').mockImplementation(async (_program, args) => {
    const call = args[1]!
    const path = call.replace(/\?.*$/, '')
    reads.push(path.startsWith('repos/') ? path.slice('repos/'.length) : path)
    if (path === 'notifications') return `HTTP/2.0 200 OK\r\nX-Poll-Interval: 60\r\n\r\n${JSON.stringify(notifications)}`
    const route = routes[path] ?? []
    if (route instanceof Error) throw route
    const value = JSON.stringify(args.includes('--slurp') ? [route] : route)
    return args.includes('--include') ? `HTTP/2.0 200 OK\r\nETag: W/"same"\r\n\r\n${value}` : value
  })
  return reads
}
const issue = (number: number, extra: Record<string, unknown> = {}) => ({ id: number, number, title: `Issue ${number}`, body: 'the body', state: 'open',
  created_at: '2026-09-09T00:00:00Z', html_url: `https://github.com/x/issues/${number}`, user: { login: 'alice', type: 'User' }, ...extra })
const notification = (repository: string, number: number) => ({ id: `n-${repository}-${number}`, updated_at: '2026-09-09T00:00:00Z', reason: 'mention',
  repository: { full_name: repository }, subject: { url: `https://api.github.com/repos/${repository}/issues/${number}`, type: 'Issue', title: '' } })
const comment = (id: number, repository: string, number: number, body = 'a comment') => ({ id, body, user: { login: 'alice', type: 'User' },
  html_url: `https://github.com/${repository}/issues/${number}#issuecomment-${id}`, issue_url: `https://api.github.com/repos/${repository}/issues/${number}`,
  created_at: new Date().toISOString(), updated_at: new Date().toISOString() })
const bare = (paths: string[]) => paths.map(path => path.split('?')[0]!)

describe('the GitHub Source with several repositories', () => {
  it('reads the earlier single repository as a one-element list, and keeps a list as stored', () => {
    const schema = githubKind.schema
    expect(schema.parse({ repository: 'acme/Widgets', cli: 'gh' })).toMatchObject({ repositories: ['acme/Widgets'] })
    expect(schema.parse({ repositories: [WIDGETS, GADGETS], cli: 'gh' })).toMatchObject({ repositories: [WIDGETS, GADGETS] })
    // A list, once stored, is authoritative: an earlier single `repository` beside it is ignored.
    expect(schema.parse({ repository: GADGETS, repositories: [WIDGETS], cli: 'gh' }).repositories).toEqual([WIDGETS])
    expect(() => schema.parse({ repositories: ['no-slash'], cli: 'gh' })).toThrow()
    expect(schema.parse({}).repositories).toEqual([])
  })

  it('checks push access to every repository, and refuses the list when one of them cannot be pushed to', async () => {
    const machine = testDeployment()
    const probe = vi.fn(async (argv: string[]) => argv[2] === 'user' ? '{"login":"agent-bot","id":7}'
      : argv[2] === 'repos/acme/gadgets' ? '{"name":"acme/gadgets","push":false}' : '{"name":"acme/widgets","push":true}')
    await expect(resolveDeployment(machine, { repositories: [WIDGETS, GADGETS], cli: 'sh' }, probe as never, '/bin'))
      .rejects.toEqual(new SetupError('repositoryReadOnly', { account: 'agent-bot', repository: GADGETS }))
    // A repository named twice is resolved once.
    const deployment = await resolveDeployment(machine, { repositories: [WIDGETS, 'ACME/Widgets'], cli: 'sh' }, probe as never, '/bin')
    expect(deployment.repositories).toEqual([WIDGETS])
    expect(probe.mock.calls.filter(([argv]) => argv[2] === `repos/${WIDGETS}`)).toHaveLength(2)
    await expect(resolveDeployment(machine, { repositories: [], cli: 'sh' }, probe as never, '/bin')).rejects.toEqual(new SetupError('repositoryUnset'))
  })

  it('limits GitHub calls to the configured repositories, by name and otherwise to the only one', async () => {
    const refused = commandError({ stderr: 'gh: Not Found (HTTP 404)', code: 1 })
    const run = vi.spyOn(Commands.prototype, 'run').mockResolvedValue('{}')
    const several = host()
    await expect(several.commands.api('issues/1')).rejects.toThrow('name one with Commands.in(repository)')
    await expect(several.commands.in('other/project').api('issues/1')).rejects.toThrow('other/project is not among them')
    await several.commands.in('ACME/Gadgets').api('issues/1')
    expect(run).toHaveBeenLastCalledWith('/bin/false', ['api', `repos/${GADGETS}/issues/1`])
    await expect(several.commands.in(WIDGETS).api('../secrets')).rejects.toThrow('restricted')
    // With one repository, calls go there without naming it.
    const one = host([WIDGETS])
    await one.commands.api('issues/1')
    expect(run).toHaveBeenLastCalledWith('/bin/false', ['api', `repos/${WIDGETS}/issues/1`])
    await expect(one.commands.in(GADGETS).api('issues/1')).rejects.toThrow('not among them')
    void refused
    several.store.close(); one.store.close()
  })

  it('routes notifications by repository full name: same-numbered Issues of two repositories are two Threads, and another repository is dropped', async () => {
    const h = host()
    h.store.set(KV.github.since, '2026-09-08T00:00:00.000Z')
    const reads = github(h, { [`repos/${WIDGETS}/issues/7`]: issue(7, { body: '@agent-bot fix widgets' }), [`repos/${GADGETS}/issues/7`]: issue(7, { title: 'Gadget seven' }),
      [`repos/${WIDGETS}/issues/7/comments`]: [], [`repos/${GADGETS}/issues/7/comments`]: [] },
    [notification('Acme/Widgets', 7), notification(GADGETS, 7), notification('other/project', 7)])
    expect(await pollRound(h)).toBe(60)
    expect(h.receive).toHaveBeenCalledTimes(2)
    // Items are read in chronological order, each in its own repository.
    const byRepository = Object.fromEntries(h.receive.mock.calls.map(([trigger]) => [trigger.meta.repository, trigger]))
    const widgets = byRepository[WIDGETS]!, gadgets = byRepository[GADGETS]!
    expect(widgets).toMatchObject({ id: key('github-issue', WIDGETS, '7'), threads: [{ source: 'github', id: 'acme/widgets#7' }], addressed: 'mention',
      channel: { thread: 'github:acme/widgets#7', address: { repository: WIDGETS, number: '7' } }, meta: { repository: WIDGETS, number: 7 } })
    expect(gadgets).toMatchObject({ id: key('github-issue', GADGETS, '7'), threads: [{ source: 'github', id: 'acme/gadgets#7' }],
      channel: { thread: 'github:acme/gadgets#7', address: { repository: GADGETS, number: '7' } }, meta: { repository: GADGETS, number: 7 } })
    // The other repository is never read.
    expect(reads).not.toContain('other/project/issues/7')
    expect(h.store.threads.get('github:acme/widgets#7')!.meta).toMatchObject({ label: '#7 Issue 7' })
    expect(h.store.threads.get('github:acme/gadgets#7')!.meta).toMatchObject({ label: '#7 Gadget seven' })
    expect(h.store.get(KV.github.cursor(WIDGETS, 7))).toBeDefined()
    expect(h.store.get(KV.github.cursor(GADGETS, 7))).toBeDefined()
    // The engine tells the Threads apart.
    expect(h.engine.candidate(widgets.id)?.strength).toBe('explicit')
    expect(h.engine.candidate(gadgets.id)).toBeUndefined()
    h.store.close()
  })

  it('observes the comment streams of every configured repository, each with its own cursor', async () => {
    const h = host()
    const reads = github(h, { notifications: [] })
    await pollRound(h)
    expect(bare(reads)).toEqual(expect.arrayContaining([`${WIDGETS}/issues/comments`, `${WIDGETS}/pulls/comments`,
      `${GADGETS}/issues/comments`, `${GADGETS}/pulls/comments`]))
    expect(h.store.get(KV.github.stream(WIDGETS, 'comments'))).toBeDefined()
    expect(h.store.get(KV.github.stream(GADGETS, 'comments'))).toBeDefined()
    // A comment of the second repository lands on that repository's Thread.
    github(h, { [`repos/${GADGETS}/issues/comments`]: [comment(1, GADGETS, 7)], [`repos/${WIDGETS}/issues/comments`]: [] })
    await pollRound(h)
    expect(h.receive.mock.calls.map(([trigger]) => [trigger.meta.repository, trigger.channel?.thread]))
      .toEqual([[GADGETS, 'github:acme/gadgets#7']])
    h.store.close()
  })

  it('does not listen to a Trigger of a repository taken off the list since', () => {
    const h = host([WIDGETS])
    const trigger = issueTrigger(issue(3), GADGETS, 'agent-bot')
    expect(h.sources.scope({ source: 'github', meta: trigger.meta })).toEqual({ listened: false, reason: 'repository_not_listened' })
    expect(h.sources.scope({ source: 'github', meta: { repository: WIDGETS, kind: 'issue' } })).toEqual({ listened: true, observed: false, row: 'issues' })
    // A Trigger stored before repositories were recorded still listens.
    expect(h.sources.scope({ source: 'github', meta: { kind: 'issue' } }).listened).toBe(true)
    h.store.close()
  })

  it('names the environment repository of a ticket by its origin: its own Issue\'s, the one named for another Source, or none', () => {
    const h = host()
    const values = (ticket: Partial<Ticket>, trigger?: Trigger) => Object.fromEntries(ticketEnvironment({ deployment: h.deployment, sources: h.sources,
      settings: h.store.settings(), ticket: { id: 't', execution: { name: 'fix', directory: '/w/fix', assignment: '' }, ...ticket } as Ticket, ...trigger ? { trigger } : {} })
      .map(variable => [variable.key, variable.value]))
    const widgets = issueTrigger(issue(7), WIDGETS, 'agent-bot')
    const gadgetsPr = pullTrigger(issue(8, { pull_request: { url: 'x' } }), GADGETS, 'agent-bot')
    expect(values({}, widgets)).toMatchObject({ DSH_SUPERAGENT_GITHUB_REPOSITORY: WIDGETS, DSH_SUPERAGENT_GITHUB_NUMBER: '7', DSH_SUPERAGENT_GITHUB_PR_HEAD: '' })
    expect(values({}, gadgetsPr)).toMatchObject({ DSH_SUPERAGENT_GITHUB_REPOSITORY: GADGETS, DSH_SUPERAGENT_GITHUB_NUMBER: '8', DSH_SUPERAGENT_GITHUB_PR_HEAD: 'refs/pull/8/head' })
    const feishu = feishuTrigger({ message_id: 'om_1', chat_id: 'oc_1', chat_type: 'group', sender_id: 'ou_alice', sender_type: 'user', content: '@bot fix the title',
      create_time: '1', mentions: [{ id: 'ou_bot' }] }, 'ou_bot', 'cli_bot')!
    // A request from another Source has the repository named at acceptance, never the first one.
    expect(values({}, feishu)).toMatchObject({ DSH_SUPERAGENT_GITHUB_REPOSITORY: '', DSH_SUPERAGENT_GITHUB_NUMBER: '', DSH_SUPERAGENT_GITHUB_PR_HEAD: '' })
    expect(values({ execution: { name: 'fix', directory: '/w/fix', assignment: '', repository: GADGETS } }, feishu)).toMatchObject({ DSH_SUPERAGENT_GITHUB_REPOSITORY: GADGETS })
    // A named repository outside the list is written nowhere.
    expect(values({ execution: { name: 'fix', directory: '/w/fix', assignment: '', repository: 'other/project' } }, feishu)).toMatchObject({ DSH_SUPERAGENT_GITHUB_REPOSITORY: '' })
    h.store.close()
  })

  it('refuses to accept a request from another Source that names no listened repository, or no Issue of it', () => {
    const h = host()
    const repositories = listenedRepositories(h.store.settings())
    expect(repositories).toEqual([WIDGETS, GADGETS])
    const feishu = { source: 'feishu' }
    expect(acceptedRepository({ source: 'github' }, {}, repositories)).toBeUndefined()
    expect(() => acceptedRepository(feishu, {}, repositories)).toThrow('name the listened repository and the Issue')
    expect(() => acceptedRepository(feishu, { repository: GADGETS }, repositories)).toThrow('owner/name#number')
    expect(() => acceptedRepository(feishu, { repository: 'other/project#12' }, repositories)).toThrow('not a listened repository')
    expect(acceptedRepository(feishu, { repository: 'ACME/Gadgets#12' }, repositories)).toEqual({ repository: GADGETS, issue: 12 })
    h.store.close()
  })

  it('finds a Thread by number only when one repository is listened to, and by repository otherwise', () => {
    const several = githubKind.find!('#7', githubKind.schema.parse(config()))
    expect(several.threads).toEqual([])
    expect(githubKind.find!('acme/gadgets#7', githubKind.schema.parse(config())).threads).toEqual([githubThreadKey(GADGETS, 7)])
    expect(githubKind.find!('https://github.com/acme/gadgets/pull/7#issuecomment-1', githubKind.schema.parse(config())).threads).toEqual([githubThreadKey(GADGETS, 7)])
    expect(githubKind.find!('#7', githubKind.schema.parse(config({ repositories: [GADGETS] }))).threads).toEqual([githubThreadKey(GADGETS, 7)])
    expect(githubThreadRef('acme/widgets#12')).toEqual({ repository: WIDGETS, number: 12 })
    expect(githubThreadRef('acme/widgets#ci:main')).toEqual({ repository: WIDGETS, branch: 'main' })
    expect(githubThreadRef('12')).toBeUndefined()
    expect(githubAddressOf('https://github.com/acme/gadgets/pull/8#discussion_r7')).toEqual({ repository: GADGETS, number: 8, pr: true, discussion: 7 })
  })

  it('keeps same-numbered pull requests of two repositories apart when a ticket claims or follows one', async () => {
    const h = host()
    const source = commentTrigger({ id: 1, body: '@agent-bot fix', user: { login: 'alice' } }, { repository: WIDGETS, number: 30, isPr: true }, 'conversation', 'agent-bot')
    h.store.triggers.save(source)
    const base: Ticket = { id: 't1', title: 'one', decisionId: 'd', mandate: { strength: 'explicit', policyVersion: '', basis: { via: 'listed' }, actor: { source: 'github', id: 'alice' }, scope: '' },
      channels: [], assignments: [], inputs: [], undelivered: [], createdAt: '', updatedAt: '', origin: { triggerId: source.id, triggerIds: [source.id] },
      execution: { name: 'fix-1', directory: '/w/fix-1', assignment: '' } }
    h.store.tickets.save(base)
    h.store.tickets.save({ ...base, id: 't2', title: 'two', decisionId: 'd2', origin: { triggerId: 'o2', triggerIds: [] },
      follows: [{ thread: githubThreadKey(GADGETS, 30), own: true }] })
    const pr = (repository: string, login = 'alice', ref = 'fix') => ({ repository, number: 30, title: 'Fix', state: 'open', html_url: `https://github.com/${repository}/pull/30`,
      user: { login }, head: { sha: 'abc', ref, repo: { full_name: repository } } })
    // The ticket's source PR is in its own repository; the same number in the other one is a stranger's.
    expect(claimPull(h, 't1', pr(WIDGETS))).toBeUndefined()
    expect(claimPull(h, 't1', pr(GADGETS))).toContain('PR does not belong to this ticket')
    expect(h.store.tickets.get('t1')!.follows).toEqual([{ thread: githubThreadKey(WIDGETS, 30), own: false }])
    // The agent's PR of the other repository on the ticket's branch is claimed there; the one t2 follows is refused for t1.
    expect(claimPull(h, 't1', pr(GADGETS, 'agent-bot', 'agent/fix-1'))).toBe('PR already belongs to another active ticket')
    expect(claimPull(h, 't1', pr(WIDGETS, 'agent-bot', 'agent/fix-1'))).toBeUndefined()
    // A pull request is read in its own repository.
    github(h, { [`repos/${GADGETS}/pulls/30`]: pr(GADGETS) })
    expect(await readPull(h, 'acme/Gadgets', 30)).toMatchObject({ repository: GADGETS, number: 30 })
    h.store.close()
  })

  it('moves schema 11 GitHub records to keys of the one repository the Source listened to', () => {
    const directory = mkdtempSync(join(tmpdir(), 'multi-repo-migration-'))
    const path = join(directory, 'db.sqlite')
    const seeded = new Store(path)
    seeded.saveSettings(SettingsSchema.parse({ sources: { github: { enabled: true, config: { repository: WIDGETS, cli: 'gh' } } } }))
    seeded.set(KV.store.schema, 11)
    const trigger = issueTrigger(issue(7), 'acme/widgets', 'agent-bot')
    const legacy = { ...trigger, id: 'legacy-7', threads: [{ source: 'github', id: '7' }], channel: { ...trigger.channel!, thread: 'github:7' },
      meta: { number: 7, isPr: false, kind: 'issue' } } as Trigger
    const { repository: _repository, ...address } = legacy.channel!.address
    legacy.channel = { ...legacy.channel!, address }
    seeded.triggers.save(legacy)
    seeded.threads.save({ key: 'github:7', ref: { source: 'github', id: '7' }, createdAt: '', subscriptions: ['t1'], correlated: ['github:8'], pending: [], meta: { isPr: false } })
    seeded.tickets.save({ id: 't1', title: 'one', decisionId: 'd', mandate: { strength: 'explicit', policyVersion: '', basis: { via: 'listed' }, actor: { source: 'github', id: 'alice' }, scope: '' },
      channels: [{ source: 'github', thread: 'github:7', address: { number: '7' } }], assignments: [], inputs: [], undelivered: [], createdAt: '', updatedAt: '',
      origin: { triggerId: legacy.id, triggerIds: [legacy.id] }, follows: [{ thread: 'github:8', own: true }] })
    seeded.set(KV.github.retries, { 9: { since: '2026-09-08T00:00:00.000Z', pr: false } as never })
    seeded.set('github-cursor:9' as never, '2026-09-09T00:00:00.000Z' as never)
    seeded.set('github-stream:issues' as never, { since: 'x' } as never)
    migrateTo12(seeded)
    expect(seeded.threads.get('github:acme/widgets#7')).toMatchObject({ ref: { source: 'github', id: 'acme/widgets#7' }, correlated: ['github:acme/widgets#8'] })
    expect(seeded.threads.get('github:7')).toBeUndefined()
    const moved = seeded.triggers.get('legacy-7')!
    expect(moved).toMatchObject({ threads: [{ source: 'github', id: 'acme/widgets#7' }], channel: { thread: 'github:acme/widgets#7', address: { repository: WIDGETS, number: '7' } },
      meta: { repository: WIDGETS, number: 7 } })
    expect(seeded.read.threadTriggers('github:acme/widgets#7').map(item => item.id)).toEqual(['legacy-7'])
    expect(seeded.tickets.get('t1')).toMatchObject({ follows: [{ thread: 'github:acme/widgets#8', own: true }], channels: [{ thread: 'github:acme/widgets#7', address: { repository: WIDGETS, number: '7' } }] })
    expect(seeded.get(KV.github.retries)).toEqual({ 'acme/widgets#9': { repository: WIDGETS, since: '2026-09-08T00:00:00.000Z', pr: false } })
    expect(seeded.get(KV.github.cursor(WIDGETS, 9))).toBe('2026-09-09T00:00:00.000Z')
    expect(seeded.keys('github-cursor:')).toEqual(['github-cursor:acme/widgets#9'])
    expect(seeded.get('github-stream:issues' as never)).toBeUndefined()
    seeded.close()
    // Opening a schema 11 database migrates it once; a schema 12 one is left as it is.
    const again = new Store(path)
    expect(again.get(KV.store.schema)).toBe(12)
    expect(again.threads.get('github:acme/widgets#7')).toBeDefined()
    again.close(); rmSync(directory, { recursive: true, force: true })
  })

  it('names the setup problem of a repository the account cannot read', () => {
    expect(SETUP_PROBLEMS.repositoryUnreadable[1]).toBe('@{account} cannot read {repository}.')
    expect(githubChannel(GADGETS, 4).address).toEqual({ repository: GADGETS, number: '4' })
    const memory = new MemoryRepositories()
    expect(memory).toBeDefined()
  })
})
