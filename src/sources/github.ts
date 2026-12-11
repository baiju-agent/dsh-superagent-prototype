/** GitHub source kind definition, notification and repository polling loops, and Cordis plugin entry. */
import type { Context } from '@deepseek-ai/cordis'
import { key, type Thread } from '../core/index.ts'
import { sameName } from '../infra/text.ts'
import { GithubAccountsFields, withRepositoryList } from '../deployment.ts'
import { CliError, validItems, type Tally } from '../infra/commands.ts'
import { ciCounts, ciFact, ciFailures, ciSummary, githubThreadContext, pullChecks } from './github-read.ts'
import { branchCiTrigger, ciTrigger, commentTrigger, CommentSchema, configured, githubAddressOf, githubCiThreadId, githubThreadKey,
  githubThreadRef, issueTrigger, IssueSchema, pullTrigger, SOURCE, triggerRepository, type PullRef } from './github-trigger.ts'
import { githubLink, sendGithub } from './github-channel.ts'
import type { GithubComment } from './github-trigger.ts'
import { HARVEST_HEALTH, harvestWatch } from './github-harvest.ts'
import { observePull, pullsOf, readPull, type Pull } from './github-pull.ts'
import { health, sourceContext, type Health, type SourceContext } from './host.ts'
import { KV } from '../kv.ts'
import { cursorAt, pause, POLL_HORIZON_MS, pollThreads as pollEach } from './poll.ts'
import type { Localized, SourceKind } from './kind.ts'
import { z } from 'zod'

export { commentTrigger, type GithubComment } from './github-trigger.ts'
/** A notification of the agent account; `subject.url` is the API address of its Issue or PR. */
const NotificationSchema = z.looseObject({
  repository: z.looseObject({ full_name: z.string() }), subject: z.looseObject({ url: z.string().nullish() }),
})

const ObservationSchema = z.object({ observeIssues: z.boolean().default(false), observePulls: z.boolean().default(false),
  observeComments: z.boolean().default(false), observeCi: z.boolean().default(false) })
/** The harvest's configuration: its switch, its interval in minutes, the label an Issue must carry, and the labels that occupy it. */
const HarvestSchema = z.object({ harvest: z.boolean().default(false), harvestMinutes: z.number().int().min(1).max(1440).default(15),
  harvestLabel: z.string().trim().min(1).max(100).default('ready'),
  harvestExclude: z.array(z.string().trim().min(1).max(100)).default(['in-progress', 'blocked', 'needs-review', 'accepted']) })
/** The GitHub Source's configuration; a stored single `repository` is read as a one-element `repositories` list. */
export const GithubConfigSchema = z.preprocess(withRepositoryList, GithubAccountsFields.extend({
  pollSeconds: z.number().int().min(60).max(3600).default(60),
  failuresBeforeError: z.number().int().min(1).max(20).default(3),
  ...ObservationSchema.shape,
  ...HarvestSchema.shape,
}).strict().transform(({ repository: _legacy, ...config }) => config))
export type GithubConfig = z.infer<typeof GithubConfigSchema>
const OBSERVED = { issues: 'observeIssues', pulls: 'observePulls', comments: 'observeComments', ci: 'observeCi' } as const
type Scope = keyof typeof OBSERVED
function scopeOf(meta: Record<string, unknown>): Scope | undefined {
  if (meta.ci === true) return typeof meta.branch === 'string' ? 'ci' : undefined
  if (meta.kind === 'issue') return 'issues'
  if (meta.kind === 'pull') return 'pulls'
  return meta.kind === 'conversation' || meta.kind === 'inline' || meta.kind === 'review' ? 'comments' : undefined
}
/** Whether a Trigger's meta names one of the configured repositories; a Trigger of a repository since removed from the list is not listened to. */
function listenedRepository(meta: Record<string, unknown>, config: GithubConfig): boolean {
  const repository = typeof meta.repository === 'string' ? meta.repository : ''
  return !repository || !!configured(config.repositories, repository)
}
const REPOSITORY: Localized = { zh: '仓库', en: 'repository' }
export const githubKind: SourceKind<GithubConfig> = {
  kind: SOURCE,
  title: { zh: 'GitHub', en: 'GitHub' },
  description: { zh: '智能体的 GitHub 账号；接收所监听仓库里发给它的通知、已订阅 Issue 与 PR 的讨论、CI 状态变化和 PR 合并关闭。', en: 'The agent\'s GitHub accounts; receives notifications to it in the listened repositories, discussion on subscribed Issues and PRs, CI changes, and PR merge or close.' },
  schema: GithubConfigSchema,
  fields: [
    { key: 'repositories', type: 'text', list: true, pattern: '[A-Za-z0-9_.\\-]+/[A-Za-z0-9_.\\-]+', label: { zh: '监听的仓库', en: 'Repositories' },
      hint: { zh: '每行一个 owner/name。这个来源接收这些仓库的通知和讨论；保存时检查智能体账号能否推送到每一个，然后重启 dsh-superagent。', en: 'One owner/name per line. This Source receives the repositories\' notifications and discussion; saving checks that the agent account can push to each of them, then restarts dsh-superagent.' } },
    { key: 'cli', type: 'text', label: { zh: '智能体的 GitHub CLI', en: 'Agent GitHub CLI' },
      hint: { zh: '命令名或绝对路径，通常是用 GH_CONFIG_DIR 登录智能体账号的 gh 包装脚本。智能体以它登录的账号行事，执行器以 gh 调用它。保存时检查它登录的账号能否推送到每个仓库，然后重启 dsh-superagent。', en: 'A command name or absolute path, usually a gh wrapper signed in to the agent account through GH_CONFIG_DIR. The agent acts as the account it is signed in to, and the Executor calls it as gh. Saving checks that this account can push to every repository, then restarts dsh-superagent.' } },
    { key: 'pollSeconds', type: 'number', advanced: true, min: 60, max: 3600, label: { zh: '轮询间隔 / 秒', en: 'Polling interval / seconds' }, hint: { zh: 'GitHub 要求更长间隔时以 GitHub 为准。', en: 'A longer interval requested by GitHub wins.' } },
    { key: 'failuresBeforeError', type: 'number', advanced: true, min: 1, max: 20, label: { zh: '连续失败几次后报告异常', en: 'Failed polls before reporting an error' }, hint: { zh: '单次网络中断会在下一次轮询时自动重试，不必报告。', en: 'A single network interruption is retried on the next poll and need not be reported.' } },
    { key: 'observeIssues', type: 'switch', label: { zh: '接收仓库里的新 Issue', en: 'Receive new Issues in the repositories' },
      hint: { zh: '打开后，没有 @ 智能体的新 Issue 也会收到，由策略的接收表决定是否成为候选。从打开的时候开始，不读以前的。对所有监听的仓库共用。', en: 'New Issues that do not mention the agent are received too, and the Policy\'s admission table decides whether they become candidates. Starts when switched on; earlier ones are not read. Shared by every listened repository.' } },
    { key: 'observePulls', type: 'switch', label: { zh: '接收仓库里的新 PR', en: 'Receive new pull requests in the repositories' },
      hint: { zh: '打开后，没有 @ 智能体的新 PR 也会收到，由策略的接收表决定是否成为候选。对所有监听的仓库共用。', en: 'New pull requests that do not mention the agent are received too, and the Policy\'s admission table decides whether they become candidates. Shared by every listened repository.' } },
    { key: 'observeComments', type: 'switch', label: { zh: '接收仓库里的评论', en: 'Receive comments in the repositories' },
      hint: { zh: '打开后，Issue 和 PR 上没有 @ 智能体的评论和代码评论也会收到，由策略的接收表决定是否成为候选。对所有监听的仓库共用。', en: 'Comments and review comments on Issues and PRs that do not mention the agent are received too, and the Policy\'s admission table decides whether they become candidates. Shared by every listened repository.' } },
    { key: 'observeCi', type: 'switch', label: { zh: '接收默认分支的 CI', en: 'Receive the default branches\' CI' },
      hint: { zh: '打开后，默认分支的 CI 失败和恢复会收到，由策略的接收表决定是否成为候选。对所有监听的仓库共用。', en: 'Failures of the default branches\' CI, and their recovery, are received, and the Policy\'s admission table decides whether they become candidates. Shared by every listened repository.' } },
    { key: 'harvest', type: 'switch', label: { zh: '按标签收割待执行的 Issue', en: 'Harvest Issues marked ready' },
      hint: { zh: '打开后，每隔一段时间逐个仓库列出带收割标签、没有占用标签的 open Issue；没有未结束工单、没有未过期 Attempt 租约的，会作为明确请求开工，不需要有人 @。不会合并、不会打 accepted、不会发生产。', en: 'When on, every interval each listened repository\'s open Issues with the harvest label and no occupying label are listed; one with no live Ticket and no unexpired Attempt lease starts as an explicit request, without anyone mentioning the agent. It never merges, adds `accepted` or deploys.' } },
    { key: 'harvestMinutes', type: 'number', advanced: true, min: 1, max: 1440, label: { zh: '收割间隔 / 分钟', en: 'Harvest interval / minutes' },
      hint: { zh: '与通知轮询分开，避免每分钟扫全库 Issue。', en: 'Separate from notification polling, so the repository\'s Issues are not listed every minute.' } },
    { key: 'harvestLabel', type: 'text', advanced: true, label: { zh: '收割标签', en: 'Harvest label' },
      hint: { zh: 'Issue 必须带这个标签才会被收割；没有标签的新 Issue 不会被收割。', en: 'An Issue must carry this label to be harvested; a new Issue without it is not.' } },
    { key: 'harvestExclude', type: 'text', list: true, advanced: true, label: { zh: '占用标签', en: 'Occupying labels' },
      hint: { zh: '每行一个。带其中任何一个标签的 Issue 不会被收割。', en: 'One per line. An Issue carrying any of them is not harvested.' } }],
  // What the Source observes across the repositories it receives in full; elsewhere, only what addresses the agent.
  scope: ({ meta }, config) => {
    const row = scopeOf(meta)
    const observed = row !== undefined && config[OBSERVED[row]]
    // A Trigger of a repository taken off the list is not listened to, as one of a disabled Source is not.
    if (!listenedRepository(meta, config)) return { listened: false, reason: 'repository_not_listened' }
    // The Source's own claim of a ready Issue: the Policy admits it as an explicit request while the harvest is on, and no table row applies to it.
    return meta.harvest === true ? { listened: true, observed: false, harvest: config.harvest } : { listened: true, observed, ...row ? { row } : {} }
  },
  health: ['github', HARVEST_HEALTH],
  channel: { send: sendGithub, link: githubLink },
  threadContext: githubThreadContext,
  // `owner/name#12`, `#12` or `12` (with one listened repository), or the page of an Issue or PR, names a Thread.
  find: (query, config) => {
    const text = query.trim()
    const page = /^https:\/\/github\.com\/([^/]+\/[^/]+)\/(?:pull|issues)\/(\d+)/.exec(text)
    const named = /^([A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+)#([1-9]\d*)$/.exec(text)
    const number = Number(named?.[2] ?? (/^#?(\d+)$/.exec(text))?.[1] ?? page?.[2])
    const repository = page?.[1] ?? (named ? configured(config.repositories, named[1]!) : config.repositories.length === 1 ? config.repositories[0] : undefined)
    return { threads: number && repository ? [githubThreadKey(repository, number)] : [], terms: [] }
  },
  policy: {
    schema: z.object({ allowed: z.array(z.object({ id: z.string().regex(/^[A-Za-z0-9-]+$/) }).strict()).default([]),
      bots: z.array(z.object({ id: z.string().regex(/^[A-Za-z0-9-]+(\[bot\])?$/) }).strict()).optional() }).strict(),
    fields: [{ key: 'allowed', type: 'rows', label: { zh: '能发起工作的 GitHub 账号', en: 'GitHub accounts that may originate work' },
      columns: [{ key: 'id', type: 'text', label: { zh: '账号', en: 'Account' }, pattern: '[A-Za-z0-9\\-]+' }] },
    { key: 'bots', type: 'rows', label: { zh: '评论可以成为候选的机器人', en: 'Bots whose comments may become candidates' },
      hint: { zh: '名单里的机器人账号（例如 dependabot[bot]）的评论在来源收到时成为推断的候选，交给评估：评论 @ 了智能体，或者打开了“接收仓库里的评论”。它们不能发起明确的请求，也不能停止工单；其他机器人的评论不接收。', en: 'A comment of a bot account on this list, such as dependabot[bot], becomes an inferred candidate for an assessment when the Source receives it: when it mentions the agent, or with Receive comments in the repositories on. Such a comment never makes an explicit request or stops a ticket; other bots\' comments are not admitted.' },
      columns: [{ key: 'id', type: 'text', label: { zh: '账号', en: 'Account' }, pattern: '[A-Za-z0-9\\-]+(\\[bot\\])?' }] }],
    explicit: { zh: '名单里的账号在 Issue 或评论里 @ 智能体的账号。', en: 'An account on the list mentions the agent\'s account in an Issue or a comment.' },
    rows(stored) {
      const config = ObservationSchema.parse(stored)
      const note = (observed: boolean | undefined) => observed ? { zh: '全部', en: 'All' } : { zh: '仅 @', en: '@ only' }
      const row = (id: Scope, label: { zh: string; en: string }) => ({ id, label, note: note(config[OBSERVED[id]]),
        cells: { listedUnaddressed: !!config[OBSERVED[id]], unlistedAddressed: true, unlistedUnaddressed: !!config[OBSERVED[id]] } })
      return [row('issues', { zh: '新 Issue', en: 'New Issues' }), row('pulls', { zh: '新 PR', en: 'New pull requests' }),
        row('comments', { zh: '评论', en: 'Comments' }),
        // CI has no sender, so only the cell of a sender off the list who does not address the agent applies.
        { id: 'ci', label: { zh: '默认分支的 CI', en: 'Default branch CI' }, note: config.observeCi ? { zh: '接收', en: 'Received' } : { zh: '不接收', en: 'Not received' },
          cells: { listedUnaddressed: false, unlistedAddressed: false, unlistedUnaddressed: !!config.observeCi } }]
    },
  },
  environment: {
    variables: [
      { key: 'DSH_SUPERAGENT_GITHUB_REPOSITORY', description: { zh: '工单的仓库，owner/name：GitHub 起源是它 Issue 或 PR 所在的仓库，其他起源是接单时指定的仓库；没有时为空，prepare 应失败。智能体在这里开的 PR，分支末段是 DSH_SUPERAGENT_NAME 时会关联到工单', en: 'The ticket\'s repository, owner/name: that of its Issue or PR, else the one named at acceptance; empty when neither, so prepare fails. A PR the agent opens here from a branch ending in DSH_SUPERAGENT_NAME binds to the ticket' } },
      { key: 'DSH_SUPERAGENT_GITHUB_REPOSITORIES', description: { zh: '这个来源监听的全部仓库，owner/name 以空格分隔', en: 'Every listened repository, owner/name separated by spaces' } },
      { key: 'DSH_SUPERAGENT_GITHUB_ACCOUNT', description: { zh: '智能体的 GitHub 账号；gh 以它登录，除自动合并外的 GitHub 操作都用 gh，不用其他账号或凭据', en: 'The agent\'s GitHub account. gh is signed in to it; use gh for every GitHub operation except auto-merge, and never another account or credential' } },
      { key: 'DSH_SUPERAGENT_GITHUB_COMMIT_EMAIL', description: { zh: '智能体账号的提交邮箱。这里的 git 没有身份：按提示词写明的作者提交，没有写明时用智能体账号和这个邮箱', en: 'Commit email of the agent\'s account. git has no identity here: commit as the author these instructions name, or as the agent\'s account with this email when they name none' } },
      { key: 'DSH_SUPERAGENT_GITHUB_NUMBER', description: { zh: '工单的 Issue 或 PR 编号；非 GitHub 起源是接单时指定的编号，没有时为空', en: 'Number of the Issue or PR that started the ticket, or that named at acceptance for another Source; empty when neither' } },
      { key: 'DSH_SUPERAGENT_GITHUB_PR_HEAD', description: { zh: '接下工单的 PR 的 head 引用 refs/pull/<编号>/head；不是 PR 时为空', en: 'Head ref refs/pull/<number>/head of the PR that started the ticket; empty when it was not a PR' } },
    ],
    values: ({ deployment, config, trigger, ticket }) => {
      const github = trigger?.threads[0]?.source === SOURCE ? trigger : undefined
      // The Issue or PR the ticket is for: its own for a GitHub origin, else the one the orchestrator named at acceptance.
      const number = Number(github?.meta.number) || ticket?.issue || 0
      // A GitHub origin is its Issue's or PR's repository; another origin has the repository the orchestrator named at
      // acceptance, and none is assumed for it: a repository outside the list is never written to.
      const named = ticket?.repository ?? ''
      const origin = github ? triggerRepository(github) : named && configured(deployment.repositories, named)
      return { DSH_SUPERAGENT_GITHUB_REPOSITORY: origin && configured(config.repositories, origin) ? origin : '',
        DSH_SUPERAGENT_GITHUB_REPOSITORIES: config.repositories.join(' '), DSH_SUPERAGENT_GITHUB_ACCOUNT: deployment.github.login, DSH_SUPERAGENT_GITHUB_COMMIT_EMAIL: deployment.github.noreply, DSH_SUPERAGENT_GITHUB_NUMBER: number ? String(number) : '',
        DSH_SUPERAGENT_GITHUB_PR_HEAD: number && github?.meta.isPr === true ? `refs/pull/${number}/head` : '' }
    },
  },
  facts: (deployment): Record<string, Localized | string> => deployment ? {
    cli: { zh: `当前账号 @${deployment.github.login}`, en: `Current account @${deployment.github.login}` },
  } : {},
}
export const name = 'dsh-superagent-github'
export const inject = ['orchestrator']
export function apply(ctx: Context): void {
  ctx.effect(() => ctx.orchestrator.sources.register(githubKind), 'github: source kind')
  ctx.effect(() => {
    const source = sourceContext(ctx.orchestrator, githubKind)
    const controller = new AbortController()
    // Unhandled rejections terminate the DSH process, so a failure escaping a loop is reported as source health instead.
    const running = watch(source, controller.signal)
      .catch((error: unknown) => { source.report('github', { state: 'error', detail: String(error) }) })
    const harvesting = harvestWatch(source, controller.signal)
      .catch((error: unknown) => { source.report(HARVEST_HEALTH, { state: 'error', detail: String(error) }) })
    return async () => { controller.abort(); await Promise.all([running, harvesting]) }
  })
}
/** Returns an error health once `failures` consecutive polls fail, or undefined so a single network interruption stays quiet. */
export function pollFailure(failures: number, threshold: number, error: unknown): Health | undefined {
  return failures >= threshold ? health('error', 'pollFailures', { count: String(failures), error: String(error) }) : undefined
}
async function watch(ctx: SourceContext, signal: AbortSignal): Promise<void> {
  let interval = 60
  let failures = 0
  await ctx.ready
  // Setup restarts dsh-superagent once it resolves the accounts; until then nothing is polled.
  if (!ctx.configured()) { ctx.report('github', health('paused', 'setupPending')); return }
  while (!signal.aborted) {
    const config = ctx.config<GithubConfig>(SOURCE)
    try {
      if (config) interval = await pollRound(ctx, signal)
      else ctx.report('github', health('paused', 'sourceOff'))
      failures = 0
    } catch (error) {
      failures += 1
      const failed = pollFailure(failures, config?.failuresBeforeError ?? 1, error)
      if (!signal.aborted && failed) ctx.report('github', failed)
    }
    await pause(Math.max(interval, ctx.config<GithubConfig>(SOURCE)?.pollSeconds ?? 60) * 1000, signal)
  }
}
/** What names an Issue or PR of the listened repositories: its repository and number. */
export interface PullId { repository: string; number: number }
const pullId = (id: PullId): string => `${id.repository}#${id.number}`
interface Round {
  started: string; signal?: AbortSignal | undefined
  pulls: Map<string, Promise<Pull>>; read: Set<string>; failures: string[]; dropped: string[]; abandoned: string[]
  tally: Tally
}
const newRound = (signal?: AbortSignal): Round => ({ started: new Date().toISOString(), signal, pulls: new Map(), read: new Set(),
  failures: [], dropped: [], abandoned: [], tally: { skipped: 0 } })
const stopped = (ctx: SourceContext, round: Round): boolean => !!round.signal?.aborted || !ctx.config(SOURCE)
export interface Retry { repository: string; since: string; pr: boolean; failedAt?: string; attempts?: number }
const RETRY_WINDOW_MS = 24 * 3600_000
/** True when GitHub returns HTTP 410 (Gone); HTTP 404 is retried because it can indicate revoked access to a private repository. */
const deleted = (error: unknown): boolean => error instanceof CliError && error.code === 410
/** The configured repository an Issue or PR Thread of this Source belongs to; a Thread of a repository no longer configured is not polled. */
function threadRepository(ctx: SourceContext, id: string): string | undefined {
  const ref = githubThreadRef(id)
  return ref && configured(ctx.deployment.repositories, ref.repository)
}
/** Records a failed read on the Thread and in the round; deleted (410) or abandoned (24h+) threads do not fail the round. */
function failed(ctx: SourceContext, round: Round, id: PullId, error: unknown, abandoned = false): void {
  const name = `${id.repository}#${id.number}`
  if (deleted(error)) round.dropped.push(name)
  else if (abandoned) round.abandoned.push(name)
  else round.failures.push(`${name}: ${String(error)}`)
  ctx.threads.patch(githubThreadKey(id.repository, id.number), { pollError: String(error) })
}
function included(raw: string): { headers: string; body: string } {
  const split = raw.search(/\r?\n\r?\n/)
  if (split < 0) throw new Error('GitHub returned no HTTP headers')
  return { headers: raw.slice(0, split), body: raw.slice(split).trim() }
}
const ListedSchema = CommentSchema.extend({ issue_url: z.string().nullish(), pull_request_url: z.string().nullish() })
/** Repository-wide event streams; GitHub's `/issues` endpoint includes PRs, and `/issues/comments` covers issue and PR conversation comments (excluding inline review comments). */
const STREAMS = [
  { id: 'issues', observed: (config: GithubConfig) => config.observeIssues || config.observePulls, path: 'issues?state=all' },
  { id: 'comments', observed: (config: GithubConfig) => config.observeComments, path: 'issues/comments?' },
  { id: 'review-comments', observed: (config: GithubConfig) => config.observeComments, path: 'pulls/comments?' },
] as const
/**
 * Polls the repository-wide streams (new Issues/PRs, comments, default-branch CI) of each configured repository; each stream
 * reads of one repository from when it was switched on, resets when switched off, and fails independently.
 */
async function pollRepository(ctx: SourceContext, round: Round): Promise<void> {
  const config = ctx.config<GithubConfig>(SOURCE)
  if (!config) return
  for (const repository of ctx.deployment.repositories) {
    for (const stream of STREAMS) {
      if (stopped(ctx, round)) return
      const name = KV.github.stream(repository, stream.id)
      if (!stream.observed(config)) { ctx.state.set(name, undefined); continue }
      try { await readStream(ctx, round, repository, stream.id, stream.path, config) }
      catch (error) { if (!stopped(ctx, round)) round.failures.push(`${repository} ${stream.id}: ${String(error)}`) }
    }
    // When CI observation is turned off, clear the failure baseline but preserve the revision counter so future triggers have unique IDs.
    if (!config.observeCi) {
      const seen = ctx.state.get(KV.github.branchCi(repository))
      ctx.state.set(KV.github.branchCi(repository), seen && { revision: seen.revision })
      continue
    }
    try { await pollBranchCi(ctx, round, repository) }
    catch (error) { if (!stopped(ctx, round)) round.failures.push(`${repository} default branch CI: ${String(error)}`) }
  }
}
/**
 * Polls one repository-wide event stream (oldest first) since its cursor and steps the cursor to five seconds before the
 * newest item (`cursorAt`), relying on Trigger ID deduplication so repeated messages are no-ops. While the cursor stays
 * unchanged (including when clamped to the hourly horizon), sending the last page's ETag makes an unchanged list return
 * HTTP 304 and cost no rate limit. Items from before their kind was switched on or beyond the horizon are ignored.
 */
async function readStream(ctx: SourceContext, round: Round, repository: string, id: string, path: string, config: GithubConfig): Promise<void> {
  const name = KV.github.stream(repository, id)
  const stored = ctx.state.get(name)
  const kinds = id === 'issues' ? [...config.observeIssues ? ['issues'] : [], ...config.observePulls ? ['pulls'] : []] : ['comments']
  const before = typeof stored?.started === 'object' ? stored.started : {}
  const started: Record<string, string> = Object.fromEntries(kinds.map(kind => [kind, before[kind] ?? round.started]))
  const horizon = Math.floor((Date.parse(round.started) - POLL_HORIZON_MS) / 3_600_000) * 3_600_000
  const since = new Date(Math.max(Date.parse(stored?.since ?? round.started), horizon)).toISOString()
  const conditional = stored?.etag && stored.since === since ? ['-H', `If-None-Match: ${stored.etag}`] : []
  let raw: string
  const listed = `${path}&sort=updated&direction=asc&per_page=100&since=${encodeURIComponent(since)}`
  try { raw = await ctx.commands.withSignal(round.signal).in(repository).api(listed, '--include', ...conditional) }
  catch (error) {
    if (error instanceof CliError && error.code === 304) return
    throw error
  }
  const { headers, body } = included(raw)
  const items = validItems(ListedSchema, z.array(z.unknown()).parse(JSON.parse(body)), round.tally)
  const { login } = ctx.deployment.github
  const fresh = (at: string | null | undefined, kind: string) =>
    kind in started && Date.parse(at ?? '') >= Math.max(Date.parse(started[kind]!), horizon)
  for (const item of items) {
    // Stopping mid-stream aborts before advancing the cursor so unread items are retried.
    if (stopped(ctx, round)) throw new Error('The GitHub Source stopped during the poll')
    if (sameName(item.user.login, login)) continue
    if (id === 'issues') {
      const issue = IssueSchema.safeParse(item)
      const pr = issue.success && !!issue.data.pull_request
      if (!issue.success || !fresh(issue.data.created_at, pr ? 'pulls' : 'issues')) continue
      await ctx.receive(pr ? pullTrigger(issue.data, repository, login) : issueTrigger(issue.data, repository, login))
      nameThread(ctx, repository, issue.data.number, issue.data.title)
      continue
    }
    const number = Number(/\/(?:issues|pulls)\/(\d+)$/.exec((id === 'comments' ? item.issue_url : item.pull_request_url) ?? '')?.[1])
    if (!number || !fresh(item.updated_at ?? item.created_at, 'comments')) continue
    const isPr = id === 'review-comments' || /\/pull\//.test(item.html_url ?? '')
    const ref: PullRef = { repository, number, isPr, ...item.html_url ? { url: item.html_url } : {} }
    const trigger = commentTrigger(item, ref, id === 'comments' ? 'conversation' : 'inline', login)
    if (trigger.text) await ctx.receive(trigger)
  }
  const newest = Math.max(...items.map(item => Date.parse(item.updated_at ?? '')).filter(Number.isFinite))
  const moved = Number.isFinite(newest) ? cursorAt(new Date(newest).toISOString()) : since
  const next = Date.parse(moved) > Date.parse(since) ? moved : since
  const etag = /^etag:\s*(.+)$/im.exec(headers)?.[1]?.trim()
  // The ETag belongs to this request, which the next round repeats only while the cursor stays unchanged.
  ctx.state.set(name, { since: next, started, ...etag && next === since ? { etag } : {} })
}
/** Polls a repository's default-branch CI checks, emitting a trigger only when the set of failing checks changes after the initial baseline. */
async function pollBranchCi(ctx: SourceContext, round: Round, repository: string): Promise<void> {
  const commands = ctx.commands.withSignal(round.signal).in(repository)
  const { default_branch: branch } = await commands.api(z.looseObject({ default_branch: z.string() }), '')
  const head = await commands.api(z.looseObject({ sha: z.string() }), `commits/${encodeURIComponent(branch)}`)
  const snapshot = await pullChecks(commands, head.sha, round.tally)
  const previous = ctx.state.get(KV.github.branchCi(repository))
  // The first observation after switching on or renaming the default branch establishes the baseline.
  const known = previous?.branch === branch ? previous.failures : undefined
  const failures = ciFailures(snapshot)
  const counts = ciCounts(snapshot)
  // Retain previous failures while checks are still running so recovery is reported only once all checks pass.
  const now = failures.length || !counts.running ? failures : known ?? []
  let revision = previous?.revision ?? 0
  if (known && JSON.stringify(now) !== JSON.stringify(known)) {
    revision += 1
    const summary = ciSummary(snapshot, branch, `github/${repository}/commits/${head.sha}/checks`)
    await ctx.receive(branchCiTrigger(repository, branch, head.sha, revision, summary, `https://github.com/${repository}/commit/${head.sha}`))
    ctx.threads.describe(`${SOURCE}:${githubCiThreadId(repository, branch)}`, { label: `${repository} CI on ${branch}`, facts: { ci: ciFact(counts) } })
  }
  ctx.state.set(KV.github.branchCi(repository), { branch, failures: now, revision })
}
/**
 * One polling round: notifications, then the observed streams of each repository, then the PRs of open tickets with their
 * CI, then subscribed Threads. Each step and each Issue, PR, or Thread fails independently so all steps run before the round
 * fails. Other read failures (including 404) fail the round toward the error threshold, whereas deleted (410) or abandoned
 * (24h+) threads are recorded only on the thread and in health detail.
 * @returns the polling interval requested by GitHub, in seconds.
 */
export async function pollRound(ctx: SourceContext, signal?: AbortSignal): Promise<number> {
  const round = newRound(signal)
  const notified = await pollNotifications(ctx, round).then(value => ({ value }), (error: unknown) => ({ error }))
  await pollRepository(ctx, round)
  await pollTicketPulls(ctx, signal, round)
  await pollThreads(ctx, signal, round)
  if ('error' in notified) throw notified.error
  const { count, interval } = notified.value
  if (signal?.aborted) return interval
  if (round.failures.length) throw new Error(`${round.failures.length} GitHub reads failed: ${round.failures.slice(0, 3).join('; ')}`)
  const byNumber = (names: string[]) => [...names].sort((a, b) => Number(a.slice(a.lastIndexOf('#') + 1)) - Number(b.slice(b.lastIndexOf('#') + 1))).join(', ')
  const dropped = (round.dropped.length ? `; deleted on GitHub: ${byNumber(round.dropped)}` : '')
    + (round.abandoned.length ? `; dropped after their reads kept failing: ${byNumber(round.abandoned)}` : '')
    + (round.tally.skipped ? `; ${round.tally.skipped} unreadable items skipped` : '')
  ctx.report('github', { state: 'ready', detail: `${count} notifications; next poll ≥ ${interval}s${dropped}`, at: round.started })
  return interval
}
/**
 * Reads the account's notifications once since the cursor, routes each by the repository's full name to a configured
 * repository (a notification of any other repository is dropped), and reads each Issue or PR they name, advancing the cursor
 * atomically with the retry map for failed reads; deleted (410) Issues are dropped once their error is recorded.
 */
async function pollNotifications(ctx: SourceContext, round: Round): Promise<{ count: number; interval: number }> {
  const { state } = ctx
  const commands = ctx.commands.withSignal(round.signal)
  const since = state.get(KV.github.since) ?? round.started
  if (state.get(KV.github.since) === undefined) state.set(KV.github.since, since)
  const path = `notifications?all=true&per_page=50&since=${encodeURIComponent(since)}`
  const raw = await commands.run(commands.deployment.github.cli, ['api', path, '--include'])
  const split = raw.search(/\r?\n\r?\n/)
  if (split < 0) throw new Error('GitHub returned no HTTP headers')
  const headers = raw.slice(0, split)
  const body = raw.slice(split).trim()
  const asked = Number(/x-poll-interval:\s*(\d+)/i.exec(headers)?.[1] ?? 60)
  const interval = Math.max(60, Number.isFinite(asked) ? asked : 60)
  const notifications = /rel="next"/.test(headers)
    ? await commands.pages(NotificationSchema, path, round.tally)
    : validItems(NotificationSchema, z.array(z.unknown()).parse(JSON.parse(body)), round.tally)
  const retries = { ...state.get(KV.github.retries) }
  // Failed items from the previous round run first, followed by newly notified items in chronological order; each is read once.
  const items = new Map(Object.entries(retries).map(([name, retry]) => [name, retry]))
  for (const notification of notifications.reverse()) {
    const repository = configured(ctx.deployment.repositories, notification.repository.full_name)
    const address = repository ? githubAddressOf(notification.subject.url ?? '') : undefined
    // A notification of a repository outside the list, or of no Issue or PR of its own, is not read.
    if (!repository || !address || !sameName(address.repository, repository) || address.discussion) continue
    const name = pullId({ repository, number: address.number })
    if (items.has(name)) continue
    items.set(name, { repository, since: [state.get(KV.github.cursor(repository, address.number)) ?? since, since].sort().at(-1)!, pr: address.pr })
  }
  for (const [name, item] of items) {
    if (stopped(ctx, round)) return { count: notifications.length, interval }
    round.read.add(name)
    try {
      await readNotified(ctx, round, item, name)
      delete retries[name]
    } catch (error) {
      if (stopped(ctx, round)) return { count: notifications.length, interval }
      const retry = { ...item, failedAt: item.failedAt ?? round.started, attempts: (item.attempts ?? 0) + 1 }
      // Abandon notification retries after 24 hours of failures so a permanently unreadable thread does not hold source health in error; its cursor stays so a later notification or thread poll still reads what was missed.
      const abandoned = Date.parse(round.started) - Date.parse(retry.failedAt) >= RETRY_WINDOW_MS
      failed(ctx, round, { repository: item.repository, number: Number(name.slice(name.lastIndexOf('#') + 1)) }, error, abandoned)
      if (!deleted(error) && !abandoned) { retries[name] = retry; continue }
      delete retries[name]
    }
  }
  ctx.atomic(() => { state.set(KV.github.since, cursorAt(round.started)); state.set(KV.github.retries, retries) })
  return { count: notifications.length, interval }
}
async function readNotified(ctx: SourceContext, round: Round, item: Retry, name: string): Promise<void> {
  const { since } = item
  const repository = item.repository
  const number = Number(name.slice(name.lastIndexOf('#') + 1))
  const commands = ctx.commands.withSignal(round.signal).in(repository)
  const thread = githubThreadKey(repository, number)
  let isPr = item.pr
  if (!isPr) {
    const issue = await commands.api(IssueSchema, `issues/${number}`)
    // `issues/<n>` also returns PRs with `pull_request` set; handle them in the PR branch below.
    isPr = !!issue.pull_request
    if (!isPr) {
      // An Issue opened by someone other than the agent since the cursor brings its body so a mention in it reaches the gate.
      // A mention added by a later edit to the body is not read: only the author can be the actor of the body.
      const { login } = ctx.deployment.github
      const opened = Date.parse(issue.created_at) >= Date.parse(since) && !sameName(issue.user.login, login)
      if (opened) await ctx.receive(issueTrigger(issue, repository, login))
      await intakeComments(ctx, { repository, number, isPr: false, url: issue.html_url }, since, round)
      nameThread(ctx, repository, number, issue.title)
    }
  }
  if (isPr) {
    const pr = await pull(ctx, round, repository, number)
    // Emit a PR description trigger for PRs opened since the cursor; its ID is the same as the one produced by the repository PR stream.
    const { login } = ctx.deployment.github
    if (pr.created_at && Date.parse(pr.created_at) >= Date.parse(since) && !sameName(pr.user.login, login)) {
      const opened = { number, title: pr.title ?? '', body: pr.body, user: pr.user, created_at: pr.created_at, html_url: pr.html_url }
      await ctx.receive(pullTrigger(opened, repository, login))
    }
    await intakeComments(ctx, { repository, number, isPr: true, url: pr.html_url, prAuthor: pr.user.login }, since, round)
    if (pr.title) nameThread(ctx, repository, number, pr.title)
  }
  ctx.state.set(KV.github.cursor(repository, number), cursorAt(round.started))
  ctx.threads.patch(thread, { pollError: undefined })
}
/** Reads and observes a PR at most once per polling round. */
function pull(ctx: SourceContext, round: Round, repository: string, number: number): Promise<Pull> {
  const name = pullId({ repository, number })
  let read = round.pulls.get(name)
  if (!read) {
    read = readPull(ctx, repository, number, round.signal).then(async pr => { await observePull(ctx, pr); return pr })
    round.pulls.set(name, read)
  }
  return read
}
async function intakeComments(ctx: SourceContext, ref: PullRef, since: string, round: Round): Promise<void> {
  const commands = ctx.commands.withSignal(round.signal).in(ref.repository)
  const { login } = ctx.deployment.github
  const kinds = ref.isPr ? ['conversation', 'inline', 'review'] as const : ['conversation'] as const
  for (const kind of kinds) {
    const suffix = `&since=${encodeURIComponent(since)}`
    const path = kind === 'conversation' ? `issues/${ref.number}/comments?per_page=100${suffix}` : kind === 'inline' ? `pulls/${ref.number}/comments?per_page=100${suffix}` : `pulls/${ref.number}/reviews?per_page=100`
    const comments = await commands.pages(CommentSchema, path, round.tally)
    for (const comment of comments) {
      // Stopping mid-read throws so the thread's cursor stays where it was.
      if (stopped(ctx, round)) throw new Error('The GitHub Source stopped during the poll')
      const timestamp = Date.parse(comment.updated_at ?? comment.submitted_at ?? comment.created_at ?? '')
      if (!Number.isFinite(timestamp) || timestamp < Date.parse(since)) continue
      if (sameName(comment.user.login, login)) continue
      // A review decision without a body still reaches the ticket: a worker may be waiting for that approval.
      const trigger = commentTrigger(comment, ref, kind, login)
      if (trigger.text) await ctx.receive(trigger)
    }
  }
}
export async function pollTicketPulls(ctx: SourceContext, signal?: AbortSignal, round = newRound(signal)): Promise<void> {
  const ids = [...new Map(ctx.tickets.open().flatMap(ticket => pullsOf(ticket, true)).map(id => [pullId(id), id])).values()]
  for (const id of ids) {
    if (stopped(ctx, round)) return
    try {
      const pr = await pull(ctx, round, id.repository, id.number)
      if (pr.state !== 'closed' && !pr.merged) await pollChecks(ctx, round, pr)
    } catch (error) { if (!stopped(ctx, round)) failed(ctx, round, id, error) }
  }
}
/** Polls a PR's CI checks; only changes after the first baseline observation become Triggers. */
async function pollChecks(ctx: SourceContext, round: Round, pr: Pull): Promise<void> {
  const { repository, number } = pr
  const snapshot = await pullChecks(ctx.commands.withSignal(round.signal).in(repository), pr.head.sha, round.tally)
  const fingerprint = key(JSON.stringify(snapshot))
  const previous = ctx.state.get(KV.github.ci(repository, number))
  if (previous?.fingerprint === fingerprint) return
  const revision = previous ? previous.revision + 1 : 0
  if (previous) await ctx.receive(ciTrigger(pr, revision, ciSummary(snapshot, `PR #${number} of ${repository}`, `github/${repository}/pulls/${number}/checks`)))
  ctx.state.set(KV.github.ci(repository, number), { fingerprint, revision })
  ctx.threads.describe(githubThreadKey(repository, number), { facts: { ci: ciFact(ciCounts(snapshot)) } })
}
function nameThread(ctx: SourceContext, repository: string, number: number, title: string): void {
  const thread = githubThreadKey(repository, number)
  ctx.threads.patch(thread, { title })
  ctx.threads.describe(thread, { label: `#${number} ${title}`, facts: { number: { value: `#${number}` }, [REPOSITORY.en]: { label: REPOSITORY, value: repository } } })
}
/** Polls subscribed Issue and PR Threads not already read in this round; a deleted (410) Issue is still polled within the horizon (costing one read) and does not fail the round. */
export async function pollThreads(ctx: SourceContext, signal?: AbortSignal, round = newRound(signal)): Promise<void> {
  await pollEach(ctx, SOURCE, () => stopped(ctx, round), async thread => {
    try { await pollThread(ctx, round, thread) }
    catch (error) {
      if (stopped(ctx, round)) throw error
      const id = pullId({ repository: threadRepository(ctx, thread.ref.id) ?? thread.ref.id, number: Number(githubThreadRef(thread.ref.id)?.number) })
      if (deleted(error)) round.dropped.push(id); else round.failures.push(`${thread.key}: ${String(error)}`)
      throw error
    }
  }, thread => round.read.has(thread.ref.id) || threadRepository(ctx, thread.ref.id) === undefined)
}
async function pollThread(ctx: SourceContext, round: Round, thread: Thread): Promise<void> {
  // A default branch's CI Thread has no Issue or PR to read; its CI arrives as Triggers.
  const ref = githubThreadRef(thread.ref.id)
  if (!ref || ref.branch !== undefined) return
  const repository = threadRepository(ctx, thread.ref.id)!
  const number = ref.number!
  if (!number) throw new Error('Subscribed thread has no GitHub issue or PR number')
  round.read.add(thread.ref.id)
  const commands = ctx.commands.withSignal(round.signal).in(repository)
  if (typeof thread.meta.isPr !== 'boolean' || typeof thread.meta.title !== 'string') {
    const issue = await commands.api(IssueSchema, `issues/${number}`)
    ctx.threads.patch(thread.key, { number, isPr: !!issue.pull_request, url: issue.html_url })
    if (issue.title) nameThread(ctx, repository, number, issue.title)
    thread = ctx.threads.get(thread.key) ?? thread
  }
  const checkpoint = KV.github.cursor(repository, number)
  const since = ctx.state.get(checkpoint) ?? thread.createdAt
  if (thread.meta.isPr === true) {
    const pr = await pull(ctx, round, repository, number)
    await intakeComments(ctx, { repository, number, isPr: true, url: pr.html_url, prAuthor: pr.user.login }, since, round)
  } else await intakeComments(ctx, { repository, number, isPr: false }, since, round)
  ctx.state.set(checkpoint, cursorAt(round.started))
}