import { expect, it, vi } from 'vitest'
import type { AgentSessionOptionsResult } from '../protocol/agent-session-options-result'
import { structuredAgentSessionSeedCatalog } from '../model-catalog/structured-agent-session-seed-catalog'
import { createStructuredSessionSelectionController } from '../selection/structured-agent-session-selection-operations'
import {
  applyStructuredAgentSessionModelCatalog,
  applyStructuredAgentSessionOptions,
  createStructuredAgentSessionOptionState
} from '../structured-agent-session-options'
import {
  structuredAgentSessionMessageSendControl,
  structuredAgentSessionOptionView
} from '../view/structured-agent-session-option-view'
import { structuredAgentSessionOptionSnapshot } from '../view/structured-agent-session-option-snapshot'
import { admitsStructuredAgentSessionOption } from './structured-agent-session-options-write-owner'
import { createStructuredAgentSessionOptionsReadOwner } from './structured-agent-session-options-read-owner'

it('hides canSwitchAccount after a failed options read until the next accepted read', async () => {
  vi.useFakeTimers()
  const seed = () => createStructuredAgentSessionOptionState('claude')
  const reader = createStructuredAgentSessionOptionsReadOwner(seed())
  const owner = ['claude', 'session-a']
  const recovered: AgentSessionOptionsResult = {
    models: [],
    current: {},
    acceptsImages: true,
    canSwitchAccount: true
  }
  let unavailable = false
  const detach = reader.attach({
    owner,
    reset: [],
    sessionId: 'session-a',
    fence: 1,
    seed,
    controller: createStructuredSessionSelectionController(() => {}),
    eligible: true,
    optionCatalog: null,
    newLaunch: false,
    coherentCatalog: false,
    authority: () => 'host',
    isCurrent: () => true,
    request: async () => {
      if (unavailable) {
        throw new Error('options unavailable')
      }
      return structuredClone(recovered)
    }
  })
  try {
    await vi.advanceTimersByTimeAsync(0)
    expect(reader.supportFor(owner)?.result.canSwitchAccount).toBe(true)

    unavailable = true
    reader.invalidate()
    await vi.advanceTimersByTimeAsync(0)
    expect(reader.supportFor(owner)?.result).toMatchObject({
      canSwitchAccount: false,
      acceptsImages: true
    })

    unavailable = false
    await vi.runAllTimersAsync()
    expect(reader.supportFor(owner)?.result.canSwitchAccount).toBe(true)
  } finally {
    detach()
    vi.useRealTimers()
  }
})

it('omits authoritative selection after markAway until the next options answer, forwarding only local picks', async () => {
  vi.useFakeTimers()
  const antigravityCatalog = structuredAgentSessionSeedCatalog('antigravity')
  const claudeCatalog = structuredAgentSessionSeedCatalog('claude')
  const answer: AgentSessionOptionsResult = {
    models: [],
    current: {
      effort: 'xhigh',
      acceptedInputSources: { effort: 'saved' },
      defaulted: []
    },
    acceptsImages: true
  }
  const seed = () => createStructuredAgentSessionOptionState('antigravity', antigravityCatalog)
  const reader = createStructuredAgentSessionOptionsReadOwner(
    applyStructuredAgentSessionOptions(seed(), antigravityCatalog, answer, { newLaunch: false })
  )

  expect(
    structuredAgentSessionMessageSendControl(
      structuredAgentSessionOptionView(reader.optionStateRef.current, undefined, {}),
      false
    )
  ).toEqual({ selection: { effort: 'xhigh' } })

  reader.markAway()
  expect(
    structuredAgentSessionMessageSendControl(
      structuredAgentSessionOptionView(reader.optionStateRef.current, undefined, {}),
      false
    )
  ).toEqual({})
  expect(
    structuredAgentSessionMessageSendControl(
      structuredAgentSessionOptionView(reader.optionStateRef.current, undefined, {
        effort: 'medium'
      }),
      false
    )
  ).toEqual({ options: { effort: 'medium' } })

  // Unpicked policy defaults (e.g. Claude fastMode=false from catalog load) must not ship as options.
  const claudeWithCatalog = applyStructuredAgentSessionModelCatalog(
    createStructuredAgentSessionOptionState('claude', claudeCatalog),
    claudeCatalog,
    {
      origin: 'probe',
      models: [
        {
          id: 'claude-sonnet-4-6',
          label: 'Sonnet 4.6',
          isDefault: true,
          efforts: [],
          supportsFastMode: true
        }
      ],
      fastModeSupport: { supported: true },
      fetchedAt: 1
    },
    { newLaunch: false }
  )
  expect(
    structuredAgentSessionMessageSendControl(
      structuredAgentSessionOptionView(claudeWithCatalog, undefined, {}),
      false
    )
  ).toEqual({})

  const detach = reader.attach({
    owner: ['antigravity', 'session-1'],
    reset: [],
    sessionId: 'session-1',
    fence: 1,
    seed,
    controller: createStructuredSessionSelectionController(() => {}),
    eligible: true,
    optionCatalog: antigravityCatalog,
    newLaunch: false,
    coherentCatalog: false,
    authority: () => 'host',
    isCurrent: () => true,
    request: async () => structuredClone(answer)
  })
  try {
    await vi.advanceTimersByTimeAsync(0)
    expect(
      structuredAgentSessionMessageSendControl(
        structuredAgentSessionOptionView(reader.optionStateRef.current, undefined, {}),
        false
      )
    ).toEqual({ selection: { effort: 'xhigh' } })
  } finally {
    detach()
    vi.useRealTimers()
  }
})

it('blocks stale model and option writes across pause/return until both options and independent catalog refresh succeed, while unlocking non-catalog agents on options', async () => {
  vi.useFakeTimers()
  const codexCatalog = structuredAgentSessionSeedCatalog('codex')
  const seedCodex = () => createStructuredAgentSessionOptionState('codex', codexCatalog)
  const reader = createStructuredAgentSessionOptionsReadOwner(seedCodex())
  const owner = ['codex', 'group-member-a']
  const controller = createStructuredSessionSelectionController(() => {})
  const admits = (id: string, value: string) => {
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
      id,
      value
    )
  }
  const optionsAnswer = (model: string, effort: string): AgentSessionOptionsResult => ({
    models: [],
    current: {
      model,
      effort,
      acceptedInputSources: { model: 'saved', effort: 'saved' },
      defaulted: []
    },
    acceptsImages: true
  })

  let resolveLate!: (result: AgentSessionOptionsResult) => void
  let mode: 'initial' | 'hang-late' | 'fail-then-recover' = 'initial'
  let failedOnce = false
  const attachCodex = (paused: boolean) =>
    reader.attach({
      owner,
      reset: [],
      sessionId: 'group-member-a',
      fence: 1,
      seed: seedCodex,
      controller,
      eligible: !paused,
      paused,
      optionCatalog: codexCatalog,
      newLaunch: false,
      coherentCatalog: true,
      authority: () => 'host',
      isCurrent: () => true,
      request: async () => {
        if (mode === 'initial') {
          return optionsAnswer('gpt-old', 'low')
        }
        if (mode === 'hang-late') {
          return await new Promise<AgentSessionOptionsResult>((resolve) => {
            resolveLate = resolve
          })
        }
        if (!failedOnce) {
          failedOnce = true
          throw new Error('transient options failure')
        }
        return optionsAnswer('gpt-new', 'xhigh')
      }
    })

  let detach = attachCodex(false)
  try {
    await vi.advanceTimersByTimeAsync(0)
    reader.receiveCatalog(
      {
        origin: 'probe',
        models: [
          {
            id: 'gpt-old',
            label: 'GPT Old',
            isDefault: true,
            efforts: [
              { value: 'low', label: 'Low' },
              { value: 'xhigh', label: 'XHigh' }
            ]
          }
        ],
        fetchedAt: 1
      },
      'settled'
    )
    expect(admits('model', 'gpt-old')).toBe(true)

    // Start an in-flight read, then switch away (paused=true) before it resolves.
    mode = 'hang-late'
    reader.invalidate()
    await vi.advanceTimersByTimeAsync(0)

    detach()
    detach = attachCodex(true)
    reader.invalidate()
    await vi.advanceTimersByTimeAsync(0)
    expect(admits('model', 'gpt-old')).toBe(false)
    expect(
      structuredAgentSessionMessageSendControl(
        structuredAgentSessionOptionView(reader.optionStateRef.current, undefined, {}),
        false
      )
    ).toEqual({})

    // A late options reply from before pausing must not restore write admission or stale selection.
    resolveLate(optionsAnswer('gpt-stale-late', 'medium'))
    await vi.advanceTimersByTimeAsync(0)
    expect(admits('model', 'gpt-old')).toBe(false)
    expect(admits('model', 'gpt-stale-late')).toBe(false)

    // Return to member A: first options attempt fails (stays locked), retry returns fresh options
    // BEFORE the independent model catalog arrives -> old model must stay rejected!
    mode = 'fail-then-recover'
    detach()
    detach = attachCodex(false)
    await vi.advanceTimersByTimeAsync(0)
    expect(admits('model', 'gpt-old')).toBe(false)

    await vi.runAllTimersAsync()
    expect(reader.getSnapshot().pendingRefresh).toBe(false)
    expect(reader.optionStateRef.current.catalog?.models.map((m) => m.id)).not.toContain('gpt-old')
    expect(reader.optionStateRef.current.verifiedModelIds).toBeUndefined()
    expect(admits('model', 'gpt-old')).toBe(false)

    // A failed independent catalog fetch (null) must keep catalog-dependent writes locked.
    reader.receiveCatalog(null, 'demand')
    expect(admits('model', 'gpt-old')).toBe(false)

    // Once the fresh catalog lands, catalog-dependent writes unlock with only the fresh models.
    reader.receiveCatalog(
      {
        origin: 'probe',
        models: [
          {
            id: 'gpt-new',
            label: 'GPT New',
            isDefault: true,
            efforts: [{ value: 'xhigh', label: 'XHigh' }]
          }
        ],
        fetchedAt: 2
      },
      'settled'
    )
    expect(reader.optionStateRef.current.verifiedModelIds).toEqual(['gpt-new'])
    expect(admits('model', 'gpt-new')).toBe(true)
    expect(
      structuredAgentSessionMessageSendControl(
        structuredAgentSessionOptionView(reader.optionStateRef.current, undefined, {}),
        false
      )
    ).toEqual({ selection: { model: 'gpt-new', effort: 'xhigh' } })
  } finally {
    detach()
  }

  // Non-catalog-dependent agent (models returned in options itself) unlocks immediately once options lands.
  const agyCatalog = structuredAgentSessionSeedCatalog('antigravity')
  const seedAgy = () => createStructuredAgentSessionOptionState('antigravity', agyCatalog)
  const agyReader = createStructuredAgentSessionOptionsReadOwner(seedAgy())
  const agyController = createStructuredSessionSelectionController(() => {})
  const attachAgy = (paused: boolean) =>
    agyReader.attach({
      owner: ['antigravity', 'group-member-b'],
      reset: [],
      sessionId: 'group-member-b',
      fence: 1,
      seed: seedAgy,
      controller: agyController,
      eligible: !paused,
      paused,
      optionCatalog: agyCatalog,
      newLaunch: false,
      coherentCatalog: false,
      authority: () => 'host',
      isCurrent: () => true,
      request: async () => ({
        models: [
          {
            id: 'gemini-fresh',
            label: 'Gemini Fresh',
            isDefault: true,
            efforts: [{ value: 'high', label: 'High' }]
          }
        ],
        current: {
          model: 'gemini-fresh',
          effort: 'high',
          acceptedInputSources: { model: 'saved', effort: 'saved' },
          defaulted: []
        },
        acceptsImages: true
      })
    })
  let detachAgy = attachAgy(true)
  try {
    await vi.advanceTimersByTimeAsync(0)
    detachAgy()
    detachAgy = attachAgy(false)
    await vi.advanceTimersByTimeAsync(0)
    const agyView = structuredAgentSessionOptionView(
      agyReader.optionStateRef.current,
      undefined,
      {}
    )
    expect(
      admitsStructuredAgentSessionOption(
        {
          controller: agyController,
          view: agyView,
          snapshot: structuredAgentSessionOptionSnapshot(agyView),
          ready: !agyReader.getSnapshot().pendingRefresh,
          providerStarting: false,
          isCurrentContext: () => true
        },
        'model',
        'gemini-fresh'
      )
    ).toBe(true)
  } finally {
    detachAgy()
    vi.useRealTimers()
  }
})

it('enforces the independent catalog barrier across dynamic coherentCatalog transitions (unknown->supported and supported->unknown)', async () => {
  vi.useFakeTimers()
  const seedCatalog = structuredAgentSessionSeedCatalog('codex')
  const seed = () => createStructuredAgentSessionOptionState('codex', seedCatalog)
  const reader = createStructuredAgentSessionOptionsReadOwner(seed())
  const controller = createStructuredSessionSelectionController(() => {})
  const owner = ['codex', 'group-member-dynamic']

  let nextModel = 'gpt-old'
  const attach = (paused: boolean, coherentCatalog: boolean) =>
    reader.attach({
      owner,
      reset: [],
      sessionId: 'group-member-dynamic',
      fence: 1,
      seed,
      controller,
      eligible: !paused,
      paused,
      optionCatalog: seedCatalog,
      newLaunch: false,
      coherentCatalog,
      authority: () => 'host',
      isCurrent: () => true,
      request: async () => ({
        models: [
          {
            id: nextModel,
            label: nextModel,
            isDefault: true,
            efforts: [{ value: 'high', label: 'High' }]
          }
        ],
        current: {
          model: nextModel,
          effort: 'high',
          acceptedInputSources: { model: 'saved', effort: 'saved' },
          defaulted: []
        },
        acceptsImages: true
      })
    })

  const admits = (id: string, value: string): boolean => {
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
      id,
      value
    )
  }

  // 1. Pause while capability is unknown (coherentCatalog=false), then return once capability is supported (true).
  // Even when options answers modelsKnown:true ahead of catalog, old/unverified models must stay rejected.
  let detach = attach(true, false)
  try {
    await vi.advanceTimersByTimeAsync(0)
    detach()
    detach = attach(false, true)
    await vi.advanceTimersByTimeAsync(0)
    expect(reader.getSnapshot().pendingRefresh).toBe(false)
    expect(admits('model', 'gpt-old')).toBe(false)

    // Only a settled catalog for this resume round unlocks model writes.
    reader.receiveCatalog(
      {
        origin: 'probe',
        models: [
          {
            id: 'gpt-verified',
            label: 'GPT Verified',
            isDefault: true,
            efforts: [{ value: 'high', label: 'High' }]
          }
        ],
        fetchedAt: 10
      },
      'settled'
    )
    expect(admits('model', 'gpt-verified')).toBe(true)

    // 2. Race: pause while unknown, resume while still unknown so options lands first, then capability flips to supported
    // before any catalog for this round settles -> catalog barrier engages immediately until catalog lands.
    detach()
    detach = attach(true, false)
    await vi.advanceTimersByTimeAsync(0)
    detach()
    detach = attach(false, false)
    await vi.advanceTimersByTimeAsync(0)
    detach()
    detach = attach(false, true)
    await vi.advanceTimersByTimeAsync(0)
    expect(admits('model', 'gpt-old')).toBe(false)

    reader.receiveCatalog(
      {
        origin: 'probe',
        models: [
          {
            id: 'gpt-after-flip',
            label: 'GPT After Flip',
            isDefault: true,
            efforts: [{ value: 'high', label: 'High' }]
          }
        ],
        fetchedAt: 11
      },
      'settled'
    )
    expect(admits('model', 'gpt-after-flip')).toBe(true)

    // 3. Downgrade supported -> unknown across pause/return must unlock on options and never deadlock.
    nextModel = 'gpt-fallback'
    detach()
    detach = attach(true, true)
    await vi.advanceTimersByTimeAsync(0)
    detach()
    detach = attach(false, false)
    await vi.advanceTimersByTimeAsync(0)
    expect(reader.getSnapshot().pendingRefresh).toBe(false)
    expect(admits('model', 'gpt-fallback')).toBe(true)
  } finally {
    detach()
    vi.useRealTimers()
  }
})
