/** The GitHub Source's slower harvest loop: it claims Issues the listened repositories mark ready and starts work on them. */
import { z } from 'zod'
import { CliError, type Tally } from '../infra/commands.ts'
import { KV } from '../kv.ts'
import { githubThreadKey, harvestTrigger, LabeledIssueSchema, SOURCE, type LabeledIssue } from './github-trigger.ts'
import type { GithubConfig } from './github.ts'
import { health, type SourceContext } from './host.ts'
import { pause } from './poll.ts'

/** The Source health entry this loop owns; it is separate from polling so a harvest failure never fails the notification poll. */
export const HARVEST_HEALTH = 'github-harvest'
/** What the harvest remembers about an Issue between rounds. */
export interface HarvestState {
  /** How many times the Issue became claimable; its Trigger ID names the current episode's generation. */
  generation: number
  /** Whether the Issue carried the harvest label without an occupying one at the last harvest. */
  claimable: boolean
  /** Whether the Trigger of the current episode was sent; an episode starts at most one. */
  emitted: boolean
  /** When the Issue was last seen in a harvest. */
  at: string
}
interface Round {
  started: string; signal?: AbortSignal | undefined; tally: Tally
  claimed: number; waiting: number; failures: string[]
  /** The repositories whose Issues were listed, and the harvest keys found claimable. */
  listed: Set<string>; claimable: Set<string>
}
const lower = (name: string): string => name.toLowerCase()
/** GitHub's `/issues` endpoint lists pull requests too; an Issue is an item without `pull_request`. */
const isIssue = (issue: LabeledIssue): boolean => !issue.pull_request
/** An Issue is claimable while it is open, carries the harvest label and none of the occupying labels. */
const claimable = (issue: LabeledIssue, config: GithubConfig): boolean => {
  const labels = new Set(issue.labels.map(item => lower(item.name)))
  return issue.state === 'open' && labels.has(lower(config.harvestLabel)) && !config.harvestExclude.some(name => labels.has(lower(name)))
}
/** The Issue or PR a harvest key names, by its repository and number. */
const keyOf = (key: string): { repository: string; number: number } => {
  const name = key.slice(KV.github.harvest.prefix.length)
  return { repository: name.slice(0, name.lastIndexOf('#')), number: Number(name.slice(name.lastIndexOf('#') + 1)) }
}

/** Whether an open Ticket is subscribed to the Issue's Thread; a ticket in any stage keeps the Issue from being claimed again. */
function liveTicketOn(ctx: SourceContext, thread: string): boolean {
  return (ctx.threads.get(thread)?.subscriptions ?? []).some(id => { const ticket = ctx.tickets.get(id); return !!ticket && !ticket.ended })
}
/**
 * Whether the Issue's repository ledger holds an Attempt lease that has not expired (`records/issues/<number>/attempts/`).
 * No attempt file, or one without `lease_until`, means no lease: the labels and a live ticket decide.
 * @throws when the ledger cannot be read, so a failed read never releases an Issue that may be leased.
 */
async function leased(ctx: SourceContext, repository: string, number: number, signal?: AbortSignal): Promise<boolean> {
  const commands = ctx.commands.withSignal(signal).in(repository)
  const path = `contents/records/issues/${number}/attempts`
  const entries = await commands.api(z.array(z.looseObject({ name: z.string(), type: z.string() })), path)
    .catch((error: unknown) => { if (error instanceof CliError && error.code === 404) return []; throw error })
  const now = Date.parse(new Date().toISOString())
  for (const entry of entries.filter(item => item.type === 'file')) {
    const raw = await commands.api(`${path}/${encodeURIComponent(entry.name)}`, '-H', 'Accept: application/vnd.github.raw')
    const until = /["']?lease_until["']?\s*[:=]\s*["']?([^"'\s,}\]]+)/.exec(raw)?.[1]
    if (until && Date.parse(until) > now) return true
  }
  return false
}
/** How many harvest Triggers wait for a decision: an episode already sent whose Thread is queued for Eval or being evaluated. */
function awaiting(ctx: SourceContext): number {
  return ctx.state.keys<HarvestState>(KV.github.harvest.prefix).filter(key => {
    if (!ctx.state.get(key)?.emitted) return false
    const { repository, number } = keyOf(key)
    const thread = ctx.threads.get(githubThreadKey(repository, number))
    return !!thread && (thread.pending.length > 0 || !!thread.evaluating)
  }).length
}

/**
 * One harvest of every configured repository: lists the open Issues that carry the harvest label, skips pull requests and
 * Issues with an occupying label, and for each remaining Issue whose episode has not started work yet, skips it while a live
 * Ticket is on its Thread or its ledger lease has not expired, and sends one Trigger when a worker slot is free. An Issue
 * that no longer qualifies ends its episode, so becoming ready again starts a new one with a new Trigger ID. Each
 * repository fails on its own; the round fails once every repository was read.
 * @returns how many Triggers were sent and how many Issues wait for a slot or a lease.
 */
export async function harvestRound(ctx: SourceContext, signal?: AbortSignal): Promise<{ claimed: number; waiting: number }> {
  const round: Round = { started: new Date().toISOString(), signal, tally: { skipped: 0 }, claimed: 0, waiting: 0, failures: [], listed: new Set(), claimable: new Set() }
  const config = ctx.config<GithubConfig>(SOURCE)
  if (!config) { ctx.report(HARVEST_HEALTH, health('paused', 'sourceOff')); return { claimed: 0, waiting: 0 } }
  if (!config.harvest) { ctx.report(HARVEST_HEALTH, health('paused', 'harvestOff')); return { claimed: 0, waiting: 0 } }
  const load = ctx.load()
  let free = load ? load.maxWorkers - load.running - load.queued - awaiting(ctx) : Number.POSITIVE_INFINITY
  for (const repository of ctx.deployment.repositories) {
    if (round.signal?.aborted) return { claimed: round.claimed, waiting: round.waiting }
    try {
      // GitHub filters by labels an Issue must all carry; the occupying labels are ruled out here, since it cannot express their absence.
      const listed = await ctx.commands.withSignal(round.signal).in(repository)
        .pages(LabeledIssueSchema, `issues?state=open&labels=${encodeURIComponent(config.harvestLabel)}&per_page=100`, round.tally)
      round.listed.add(repository)
      for (const issue of listed.filter(item => isIssue(item) && claimable(item, config))) {
        if (round.signal?.aborted) return { claimed: round.claimed, waiting: round.waiting }
        const name = KV.github.harvest(repository, issue.number)
        round.claimable.add(name)
        const previous = ctx.state.get(name)
        // An Issue that was claimable at the last harvest stays in its episode; any other starts a new one.
        const episode = previous?.claimable ? previous : { generation: (previous?.generation ?? 0) + 1, claimable: true, emitted: false, at: round.started }
        if (!episode.emitted) {
          if (liveTicketOn(ctx, githubThreadKey(repository, issue.number)) || free <= 0 || await leased(ctx, repository, issue.number, round.signal)) round.waiting += 1
          else {
            // Only a Trigger that entered the domain consumes the episode; one the Source filtered is tried again next round.
            const result = await ctx.receive(harvestTrigger(issue, repository, episode.generation))
            if (result !== 'filtered') { episode.emitted = true; round.claimed += 1; free -= 1 }
          }
        }
        ctx.state.set(name, { ...episode, claimable: true, at: round.started })
      }
    } catch (error) {
      if (!round.signal?.aborted) round.failures.push(`${repository}: ${String(error)}`)
    }
  }
  // An Issue that no longer qualifies ends its episode, so that it starts a new one once it qualifies again. A repository
  // whose listing failed says nothing about its Issues.
  for (const key of ctx.state.keys<HarvestState>(KV.github.harvest.prefix)) {
    const state = ctx.state.get(key)
    if (state?.claimable && !round.claimable.has(key) && round.listed.has(keyOf(key).repository)) ctx.state.set(key, { ...state, claimable: false, at: round.started })
  }
  if (round.failures.length) throw new Error(`${round.failures.length} harvests failed: ${round.failures.slice(0, 3).join('; ')}`)
  const skipped = round.tally.skipped ? `; ${round.tally.skipped} unreadable items skipped` : ''
  ctx.report(HARVEST_HEALTH, { state: 'ready', at: round.started,
    detail: `${round.claimed} claimed, ${round.waiting} waiting in ${round.listed.size} repositories; next harvest in ${config.harvestMinutes} min${skipped}` })
  return { claimed: round.claimed, waiting: round.waiting }
}
/**
 * Runs the harvest every `harvestMinutes` until the Source stops. It waits for setup like the polling loop, reports
 * `harvestOff` while the switch is off, and reports an error only after `failuresBeforeError` consecutive failures.
 */
export async function harvestWatch(ctx: SourceContext, signal: AbortSignal): Promise<void> {
  let failures = 0
  await ctx.ready
  if (!ctx.configured()) { ctx.report(HARVEST_HEALTH, health('paused', 'setupPending')); return }
  while (!signal.aborted) {
    const config = ctx.config<GithubConfig>(SOURCE)
    try {
      await harvestRound(ctx, signal)
      failures = 0
    } catch (error) {
      failures += 1
      if (!signal.aborted && failures >= (config?.failuresBeforeError ?? 1)) {
        ctx.report(HARVEST_HEALTH, health('error', 'harvestFailures', { count: String(failures), error: String(error) }))
      }
    }
    await pause((config?.harvestMinutes ?? 15) * 60_000, signal)
  }
}
