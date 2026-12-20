import { describe, expect, it, vi } from 'vitest'
import type { AgentSessionModelCatalogResult } from '../../agent-session-wire'
import {
  isHostModelListingWaitInFlight,
  joinHostModelListingWait
} from './host-model-listing-waits'
import { structuredAgentSessionSeedCatalog } from './structured-agent-session-seed-catalog'
import { createStructuredAgentSessionOptionState } from '../structured-agent-session-options'
import { createStructuredSessionSelectionController } from '../selection/structured-agent-session-selection-operations'
import { createStructuredAgentSessionOptionsReadOwner } from '../reconciliation/structured-agent-session-options-read-owner'
import { structuredAgentSessionOptionView } from '../view/structured-agent-session-option-view'
import { structuredAgentSessionOptionSnapshot } from '../view/structured-agent-session-option-snapshot'
import { admitsStructuredAgentSessionOption } from '../reconciliation/structured-agent-session-options-write-owner'

const flushTasks = (): Promise<void> => new Promise((resolve) => setTimeout(resolve, 0))

describe('host-model-listing-waits A->B->A retirement', () => {
  it('retires an in-flight listing wait when the last joiner leaves so a returning member ignores stale late responses and unlocks only on its fresh read', async () => {
    const key = 'remote:host-1\u0000codex\u0000group-member-a'
    const seedCatalog = structuredAgentSessionSeedCatalog('codex')
    const seed = () => createStructuredAgentSessionOptionState('codex', seedCatalog)
    const reader = createStructuredAgentSessionOptionsReadOwner(seed())
    const controller = createStructuredSessionSelectionController(() => {})
    const attach = (paused: boolean) =>
      reader.attach({
        owner: ['codex', 'group-member-a'],
        reset: [],
        sessionId: 'group-member-a',
        fence: 1,
        seed,
        controller,
        eligible: !paused,
        paused,
        optionCatalog: seedCatalog,
        newLaunch: false,
        coherentCatalog: true,
        authority: () => 'host',
        isCurrent: () => true,
        request: async () => ({
          models: [],
          modelsKnown: false,
          current: {
            model: 'gpt-fresh',
            effort: 'high',
            acceptedInputSources: { model: 'saved', effort: 'saved' },
            defaulted: []
          },
          acceptsImages: true
        })
      })
    const admits = (model: string): boolean => {
      const view = structuredAgentSessionOptionView(reader.optionStateRef.current, undefined, {})
      return admitsStructuredAgentSessionOption(
        {
          controller,
          view,
          snapshot: structuredAgentSessionOptionSnapshot(view),
          ready: !reader.getSnapshot().pendingRefresh,
          providerStarting: false,
          isCurrentContext: () => true
        },
        'model',
        model
      )
    }

    // Round 1 (member A active): start an in-flight listing wait whose remote read has not settled yet.
    let resolveStale!: (catalog: AgentSessionModelCatalogResult) => void
    const staleRead = vi.fn(
      () =>
        new Promise<AgentSessionModelCatalogResult>((resolve) => {
          resolveStale = resolve
        })
    )
    const round1Received: (AgentSessionModelCatalogResult | null)[] = []
    let detach = attach(false)
    const leaveRound1 = joinHostModelListingWait(key, staleRead, (catalog) => {
      round1Received.push(catalog)
    })
    expect(isHostModelListingWaitInFlight(key)).toBe(true)

    // Switch A -> B: member A pauses and its last listing joiner leaves before staleRead settles.
    leaveRound1()
    detach()
    detach = attach(true)
    expect(isHostModelListingWaitInFlight(key)).toBe(false)

    // Switch B -> A: member A returns and starts a fresh listing read while staleRead is still pending.
    detach()
    detach = attach(false)
    await flushTasks()

    let resolveFresh!: (catalog: AgentSessionModelCatalogResult) => void
    const freshRead = vi.fn(
      () =>
        new Promise<AgentSessionModelCatalogResult>((resolve) => {
          resolveFresh = resolve
        })
    )
    const round2Received: (AgentSessionModelCatalogResult | null)[] = []
    const leaveRound2 = joinHostModelListingWait(key, freshRead, (catalog) => {
      round2Received.push(catalog)
      reader.receiveCatalog(catalog, 'settled')
    })

    try {
      expect(freshRead).toHaveBeenCalledTimes(1)

      // The abandoned Round 1 promise resolves late with a stale model list: must be ignored
      // and must NOT clear catalogRefreshPending or unlock stale models on the returning member.
      resolveStale({
        origin: 'probe',
        models: [
          {
            id: 'gpt-stale',
            label: 'GPT Stale',
            isDefault: true,
            efforts: [{ value: 'high', label: 'High' }]
          }
        ],
        fetchedAt: 1
      })
      await flushTasks()

      expect(round1Received).toEqual([])
      expect(round2Received).toEqual([])
      expect(reader.optionStateRef.current.catalogRefreshPending).toBe(true)
      expect(admits('gpt-stale')).toBe(false)

      // Once Round 2's fresh read settles, only the fresh catalog unlocks write admission.
      resolveFresh({
        origin: 'probe',
        models: [
          {
            id: 'gpt-fresh',
            label: 'GPT Fresh',
            isDefault: true,
            efforts: [{ value: 'high', label: 'High' }]
          }
        ],
        fetchedAt: 2
      })
      await flushTasks()

      expect(round2Received).toHaveLength(1)
      expect(reader.optionStateRef.current.catalogRefreshPending).toBeUndefined()
      expect(admits('gpt-fresh')).toBe(true)
      expect(isHostModelListingWaitInFlight(key)).toBe(false)
    } finally {
      leaveRound2()
      detach()
    }
  })

  it('still coalesces concurrent joiners while at least one joiner remains active', async () => {
    const key = 'remote:host-2\u0000codex\u0000shared-chat'
    let resolveRead!: (catalog: AgentSessionModelCatalogResult) => void
    const read = vi.fn(
      () =>
        new Promise<AgentSessionModelCatalogResult>((resolve) => {
          resolveRead = resolve
        })
    )
    const receivedA: (AgentSessionModelCatalogResult | null)[] = []
    const receivedB: (AgentSessionModelCatalogResult | null)[] = []
    const leaveA = joinHostModelListingWait(key, read, (catalog) => receivedA.push(catalog))
    const leaveB = joinHostModelListingWait(key, read, (catalog) => receivedB.push(catalog))

    // Leaving one of two active joiners keeps the shared wait alive for the remaining joiner.
    leaveA()
    expect(isHostModelListingWaitInFlight(key)).toBe(true)
    expect(read).toHaveBeenCalledTimes(1)

    resolveRead({
      origin: 'probe',
      models: [
        {
          id: 'gpt-shared',
          label: 'GPT Shared',
          isDefault: true,
          efforts: [{ value: 'high', label: 'High' }]
        }
      ],
      fetchedAt: 3
    })
    await flushTasks()

    expect(receivedA).toEqual([])
    expect(receivedB).toHaveLength(1)
    expect(isHostModelListingWaitInFlight(key)).toBe(false)
    leaveB()
  })
})
