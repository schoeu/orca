// @orca-isolated-worker -- fakes only bottom socket/store boundaries to drive real status owner, capability evidence, and transport generation.
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { BOTS_SHARE_WORKSPACES_CAPABILITY } from '../../../../shared/bot-runtime-capabilities'
import type { KnownRuntimeEnvironment } from '../../../../shared/remote-runtime/host-catalog/runtime-environments'
import {
  setSharedHosts,
  type SharedHost
} from '../../../../shared/remote-runtime/pairing/shared-host-keys'
import { ELECTRON_REMOTE_RUNTIME_CLIENT_CAPABILITIES } from '../../../../shared/remote-runtime/protocol/electron-remote-runtime-client-capabilities'
import {
  REMOTE_RUNTIME_SHARED_CONTROL_CAPABILITY,
  REMOTE_RUNTIME_SHARED_CONTROL_STREAMS_CAPABILITY
} from '../../../../shared/remote-runtime/protocol/host-runtime-capabilities'
import { IDLE_PASSIVE_CONTROL_CLIENT_CAPABILITY } from '../../../../shared/remote-runtime/protocol/orcad-runtime-capabilities'
import { RemoteRuntimeClientError } from '../../../../shared/remote-runtime/remote-runtime-client-error'
import type {
  RemoteRuntimeSharedConnectionDiagnostics,
  RemoteRuntimeSharedControlConnectionOptions
} from '../../../../shared/remote-runtime/control/remote-runtime-shared-control-types'

type FakeSharedConnection = {
  environmentId: string
  options: RemoteRuntimeSharedControlConnectionOptions
  state: RemoteRuntimeSharedConnectionDiagnostics['state']
  readyGate: Promise<void> | null
  onReadyWait: (() => void) | null
  socketGeneration: { peek: () => number }
  emitDiagnostics: (state: RemoteRuntimeSharedConnectionDiagnostics['state']) => void
  simulateDisconnect: () => void
  request: (
    method: string,
    params: unknown,
    timeoutMs: number,
    ...rest: unknown[]
  ) => Promise<unknown>
  subscribe: (
    method: string,
    params: unknown,
    timeoutMs: number,
    callbacks: unknown,
    signal?: AbortSignal,
    stream?: { idlePassive?: true; beforeSend?: () => void }
  ) => Promise<{ requestId: string; close: () => void; sendBinary: () => boolean }>
  getDiagnostics: () => RemoteRuntimeSharedConnectionDiagnostics
  reconnectNow: () => void
  pauseStandingRetry: () => void
  retryNow: () => boolean
  close: () => void
}

const harness = vi.hoisted(() => {
  const environments = new Map<string, KnownRuntimeEnvironment>()
  const sharedConnections = new Map<string, FakeSharedConnection>()
  const oneShotStatus = vi.fn()
  const sharedStatus = vi.fn()
  const sharedSubscribes = vi.fn()
  const dedicatedSubscribes = vi.fn()
  return {
    environments,
    sharedConnections,
    oneShotStatus,
    sharedStatus,
    sharedSubscribes,
    dedicatedSubscribes
  }
})

vi.mock('../../../../shared/remote-runtime/host-store/runtime-environment-store', () => ({
  resolveEnvironment: async (_userDataPath: string, selector: string) => {
    const found = harness.environments.get(selector)
    if (!found) {
      throw new Error(`Unknown environment: ${selector}`)
    }
    return found
  }
}))
vi.mock('../../../../shared/remote-runtime/host-store/runtime-environment-usage-record', () => ({
  recordRuntimeEnvironmentUsage: () => {}
}))
vi.mock('../../../ephemeral-vm/recipe-vm-asleep', () => ({
  isRecipeVmEnvironmentAsleep: async () => false,
  prepareRecipeVmServerSleepCheck: () => async () => false
}))
vi.mock('../connectivity/runtime-environment-manual-disconnect', () => ({
  isRuntimeEnvironmentManuallyDisconnected: () => false
}))
vi.mock('../status/runtime-environment-contact-loss', () => ({
  noteRuntimeEnvironmentStatusContact: () => {},
  noteRuntimeEnvironmentSharedControlContact: () => {}
}))
vi.mock('../connections/runtime-environment-relay-link', () => ({
  controlLinkOptions: () => ({}),
  claimRelayOneLink: () => {},
  releaseRemoteRuntimeOneLink: () => {}
}))
vi.mock('../connections/paired-desktop-account-declaration', () => ({
  declarePairedDesktopAccount: () => {}
}))
vi.mock('../../browser/desktop-browser-bridge-reconcile', () => ({
  notifyDesktopBrowserBridgeSharedControlReady: () => {}
}))
vi.mock('../../../wsl/host-lifecycle/wsl-host-client-declaration', () => ({
  declareWslHostClient: async () => {}
}))
vi.mock('../../../../shared/remote-runtime/requests/remote-runtime-request-socket', () => ({
  sendRemoteRuntimeRequestOnSocket: harness.oneShotStatus
}))
vi.mock('../../../../shared/remote-runtime/requests/remote-runtime-subscription-transport', () => ({
  subscribeRemoteRuntimeTransport: harness.dedicatedSubscribes
}))
vi.mock(
  '../../../../shared/remote-runtime/control/remote-runtime-shared-control-connection',
  () => ({
    RemoteRuntimeSharedControlConnection: class MockSharedControlConnection {
      readonly environmentId: string
      readonly options: RemoteRuntimeSharedControlConnectionOptions
      state: RemoteRuntimeSharedConnectionDiagnostics['state'] = 'closed'
      readyGate: Promise<void> | null = null
      onReadyWait: (() => void) | null = null
      private generation = 1
      readonly socketGeneration = { peek: () => this.generation }

      constructor(_connection: unknown, options: RemoteRuntimeSharedControlConnectionOptions = {}) {
        this.options = options
        this.environmentId = options.environmentId ?? 'unknown'
        harness.sharedConnections.set(this.environmentId, this)
      }

      getDiagnostics(): RemoteRuntimeSharedConnectionDiagnostics {
        return {
          state: this.state,
          pendingRequestCount: 0,
          subscriptionCount: 0,
          lastError: null,
          lastClose: null,
          lastCloseCause: undefined,
          lastConnectedAt: this.state === 'ready' ? 1 : null,
          lastRttMs: undefined,
          reconnectAttempt: 0,
          unresponsiveSince: undefined
        }
      }

      emitDiagnostics(nextState: RemoteRuntimeSharedConnectionDiagnostics['state']): void {
        this.state = nextState
        this.options.onDiagnosticsChanged?.(this.getDiagnostics())
      }

      simulateDisconnect(): void {
        this.generation += 1
        this.options.onSocketClosed?.({
          cause: 'socket_close',
          errorCode: null,
          closeCode: 1006,
          state: this.state === 'reconnecting' ? 'closed' : this.state,
          lastRttMs: null,
          socketUptimeMs: 100,
          readyUptimeMs: 100,
          reconnectAttempt: 0,
          pendingRequestCount: 0,
          subscriptionCount: 0
        })
        this.emitDiagnostics('reconnecting')
      }

      request(method: string, params: unknown, timeoutMs: number): Promise<unknown> {
        return harness.sharedStatus(this.environmentId, method, params, timeoutMs)
      }

      async subscribe(
        method: string,
        params: unknown,
        timeoutMs: number,
        callbacks: unknown,
        signal?: AbortSignal,
        stream?: { idlePassive?: true; beforeSend?: () => void }
      ) {
        if (this.readyGate) {
          this.onReadyWait?.()
          await this.readyGate
        }
        signal?.throwIfAborted()
        stream?.beforeSend?.()
        return harness.sharedSubscribes(this.environmentId, method, params, timeoutMs, callbacks)
      }

      reconnectNow(): void {}
      pauseStandingRetry(): void {}
      retryNow(): boolean {
        return false
      }
      close(): void {
        this.state = 'closed'
      }
    }
  })
)

const { subscribeSupportRoutedRuntimeEnvironment } =
  await import('./runtime-environment-support-routing')
const { resetSharedControlSupport } =
  await import('../connections/runtime-environment-shared-control-support')
const { closeRemoteRuntimeRequestConnection, getOwnedRuntimeEnvironmentStatusOwner } =
  await import('../connections/runtime-environment-request-connections')
const { getRuntimeEnvironmentTransportGeneration } =
  await import('../connections/runtime-environment-transport-generation')
const { advanceRuntimeEnvironmentCapabilityIncarnation } =
  await import('../connections/runtime-environment-capability-evidence')

function makeEnv(
  id: string,
  overrides: { pairingRevision?: number; deviceToken?: string; runtimeId?: string | null } = {}
): KnownRuntimeEnvironment {
  // oxlint-disable-next-line typescript/consistent-type-assertions -- SAFETY: test environment satisfies paired connection and status owner fields.
  const environment = {
    id,
    name: id,
    preferredEndpointId: 'ep-1',
    endpoints: [
      {
        id: 'ep-1',
        endpoint: `ws://${id}:4100`,
        publicKeyB64: `pk-${id}`,
        deviceToken: overrides.deviceToken ?? `tok-${id}`
      }
    ],
    runtimeId: overrides.runtimeId ?? `rt-${id}`,
    pairingRevision: overrides.pairingRevision ?? 1,
    createdAt: 1,
    updatedAt: 1
  } as KnownRuntimeEnvironment
  harness.environments.set(id, environment)
  return environment
}

function statusOk(runtimeId: string, capabilities: readonly string[]) {
  return {
    ok: true as const,
    id: 'status-1',
    _meta: { runtimeId },
    result: {
      capabilities: [...capabilities],
      pairedDeviceId: 'dev-1'
    }
  }
}

describe('support-routed transcript and worker dock streams on real status owner and transport generation', () => {
  beforeEach(() => {
    resetSharedControlSupport()
    harness.environments.clear()
    harness.sharedConnections.clear()
    setSharedHosts(null)
    harness.oneShotStatus.mockReset()
    harness.sharedStatus.mockReset()
    harness.sharedSubscribes.mockReset()
    harness.dedicatedSubscribes.mockReset()
    harness.sharedSubscribes.mockResolvedValue({
      requestId: 'shared-1',
      close: () => {},
      sendBinary: () => false
    })
    harness.dedicatedSubscribes.mockResolvedValue({
      requestId: 'dedicated-1',
      close: () => {},
      sendBinary: () => false
    })
  })

  afterEach(() => {
    for (const id of harness.environments.keys()) {
      closeRemoteRuntimeRequestConnection(id)
    }
    setSharedHosts(null)
    resetSharedControlSupport()
  })

  it('keeps cold-start transport generation stable during initial establish (R5) while still rejecting a genuine re-pair', async () => {
    const environment = makeEnv('env-cold')
    const initialGeneration = getRuntimeEnvironmentTransportGeneration(environment.id)
    const isCurrent = () =>
      getRuntimeEnvironmentTransportGeneration(environment.id) === initialGeneration

    harness.oneShotStatus.mockResolvedValueOnce(
      statusOk('rt-env-cold', [
        REMOTE_RUNTIME_SHARED_CONTROL_CAPABILITY,
        REMOTE_RUNTIME_SHARED_CONTROL_STREAMS_CAPABILITY
      ])
    )

    const subscription = await subscribeSupportRoutedRuntimeEnvironment({
      userDataPath: '/tmp/user-data',
      environment,
      method: 'agentSession.subscribe',
      params: { sessionId: 'sess-cold' },
      timeoutMs: 15_000,
      callbacks: { onEvent: () => {}, onClose: () => {} },
      isCurrent
    })

    expect(subscription.requestId).toBe('shared-1')
    expect(getRuntimeEnvironmentTransportGeneration(environment.id)).toBe(initialGeneration)
    expect(harness.sharedSubscribes).toHaveBeenCalledTimes(1)
    expect(harness.dedicatedSubscribes).not.toHaveBeenCalled()

    // Genuine re-pair mid-probe must retire the prior transport generation and reject without dialing fallback.
    const repairedEnv = makeEnv('env-repair')
    const repairGen = getRuntimeEnvironmentTransportGeneration(repairedEnv.id)
    harness.oneShotStatus.mockImplementationOnce(async () => {
      advanceRuntimeEnvironmentCapabilityIncarnation(repairedEnv.id)
      throw new RemoteRuntimeClientError('runtime_timeout', 'timed out during re-pair')
    })

    await expect(
      subscribeSupportRoutedRuntimeEnvironment({
        userDataPath: '/tmp/user-data',
        environment: repairedEnv,
        method: 'agentSession.subscribe',
        params: { sessionId: 'sess-repair' },
        timeoutMs: 15_000,
        callbacks: { onEvent: () => {}, onClose: () => {} },
        isCurrent: () => getRuntimeEnvironmentTransportGeneration(repairedEnv.id) === repairGen
      })
    ).rejects.toThrow('Runtime environment pairing changed; refresh and try again')
    expect(harness.dedicatedSubscribes).not.toHaveBeenCalled()
  })

  it('refuses cached shared-control streams once the real status owner becomes blocked (authenticationRejected) without shared send or fallback (R4)', async () => {
    const environment = makeEnv('env-revoked')
    const generation = getRuntimeEnvironmentTransportGeneration(environment.id)
    const isCurrent = () => getRuntimeEnvironmentTransportGeneration(environment.id) === generation

    harness.oneShotStatus.mockResolvedValueOnce(
      statusOk('rt-env-revoked', [
        REMOTE_RUNTIME_SHARED_CONTROL_CAPABILITY,
        REMOTE_RUNTIME_SHARED_CONTROL_STREAMS_CAPABILITY
      ])
    )
    await subscribeSupportRoutedRuntimeEnvironment({
      userDataPath: '/tmp/user-data',
      environment,
      method: 'agentSession.subscribe',
      params: { sessionId: 'sess-1' },
      timeoutMs: 15_000,
      callbacks: { onEvent: () => {}, onClose: () => {} },
      isCurrent
    })
    expect(harness.sharedSubscribes).toHaveBeenCalledTimes(1)
    harness.sharedSubscribes.mockClear()
    harness.oneShotStatus.mockClear()

    // Revoke the pairing on the real status owner while capability evidence still holds the prior accepted verdict.
    const owner = getOwnedRuntimeEnvironmentStatusOwner(environment.id)
    expect(owner).toBeDefined()
    owner!.authenticationRejected('Device token revoked', 'unauthorized')

    await expect(
      subscribeSupportRoutedRuntimeEnvironment({
        userDataPath: '/tmp/user-data',
        environment,
        method: 'agentSession.subscribe',
        params: { sessionId: 'sess-2' },
        timeoutMs: 15_000,
        callbacks: { onEvent: () => {}, onClose: () => {} },
        isCurrent
      })
    ).rejects.toMatchObject({ code: 'unauthorized' })
    expect(harness.sharedSubscribes).not.toHaveBeenCalled()
    expect(harness.dedicatedSubscribes).not.toHaveBeenCalled()
    expect(harness.oneShotStatus).not.toHaveBeenCalled()
  })

  it('never trusts stale streams=true across a same-pairing reconnect to a downgraded host, both before status lands and during an in-flight ensureReady race (R4)', async () => {
    const environment = makeEnv('env-downgrade')
    const generation = getRuntimeEnvironmentTransportGeneration(environment.id)
    const isCurrent = () => getRuntimeEnvironmentTransportGeneration(environment.id) === generation

    // 1. Initial verification succeeds with shared-control-streams.v1 and socket reaches ready.
    harness.oneShotStatus.mockResolvedValueOnce(
      statusOk('rt-env-downgrade', [
        REMOTE_RUNTIME_SHARED_CONTROL_CAPABILITY,
        REMOTE_RUNTIME_SHARED_CONTROL_STREAMS_CAPABILITY
      ])
    )
    await subscribeSupportRoutedRuntimeEnvironment({
      userDataPath: '/tmp/user-data',
      environment,
      method: 'agentSession.subscribe',
      params: { sessionId: 'sess-initial' },
      timeoutMs: 15_000,
      callbacks: { onEvent: () => {}, onClose: () => {} },
      isCurrent
    })
    const connection = harness.sharedConnections.get(environment.id)!
    expect(connection).toBeDefined()
    harness.sharedStatus.mockResolvedValueOnce(
      statusOk('rt-env-downgrade', [
        REMOTE_RUNTIME_SHARED_CONTROL_CAPABILITY,
        REMOTE_RUNTIME_SHARED_CONTROL_STREAMS_CAPABILITY
      ])
    )
    connection.emitDiagnostics('ready')
    await vi.waitFor(() => expect(harness.sharedStatus).toHaveBeenCalledTimes(1))
    harness.sharedSubscribes.mockClear()

    // 2. Host restarts downgraded (same pairing, no shared-control-streams.v1). Hold the new
    // socket's status.get in flight while a new subscribe starts immediately after socket ready.
    let resolveDowngradedStatus!: (value: unknown) => void
    harness.sharedStatus.mockImplementationOnce(
      () =>
        new Promise((resolve) => {
          resolveDowngradedStatus = resolve
        })
    )
    connection.simulateDisconnect()
    connection.emitDiagnostics('ready')

    const pendingSub = subscribeSupportRoutedRuntimeEnvironment({
      userDataPath: '/tmp/user-data',
      environment,
      method: 'orchestration.workerDockSubscribe',
      params: { party: 'session:sess-after-downgrade' },
      timeoutMs: 15_000,
      callbacks: { onEvent: () => {}, onClose: () => {} },
      isCurrent
    })
    await Promise.resolve()
    // Must wait for the new socket's status verification instead of trusting stale streams=true.
    expect(harness.sharedSubscribes).not.toHaveBeenCalled()

    resolveDowngradedStatus(
      statusOk('rt-env-downgrade', [REMOTE_RUNTIME_SHARED_CONTROL_CAPABILITY])
    )
    const downgradedSub = await pendingSub
    expect(downgradedSub.requestId).toBe('dedicated-1')
    expect(harness.sharedSubscribes).not.toHaveBeenCalled()
    expect(harness.dedicatedSubscribes).toHaveBeenCalledTimes(1)

    // 3. Re-upgrade host, then race a disconnect while subscribe is awaiting ensureReady():
    // beforeSend must reject without emitting the subscribe frame on the unverified socket.
    harness.sharedStatus.mockResolvedValueOnce(
      statusOk('rt-env-downgrade', [
        REMOTE_RUNTIME_SHARED_CONTROL_CAPABILITY,
        REMOTE_RUNTIME_SHARED_CONTROL_STREAMS_CAPABILITY
      ])
    )
    connection.simulateDisconnect()
    connection.emitDiagnostics('ready')
    await vi.waitFor(() =>
      expect(getOwnedRuntimeEnvironmentStatusOwner(environment.id)?.read().verification).toBe(
        'verified'
      )
    )

    let releaseReady!: () => void
    let enteredReadyWait!: () => void
    const readyWaitEntered = new Promise<void>((resolve) => {
      enteredReadyWait = resolve
    })
    connection.onReadyWait = enteredReadyWait
    connection.readyGate = new Promise<void>((resolve) => {
      releaseReady = resolve
    })
    const racingSub = subscribeSupportRoutedRuntimeEnvironment({
      userDataPath: '/tmp/user-data',
      environment,
      method: 'agentSession.subscribe',
      params: { sessionId: 'sess-race' },
      timeoutMs: 15_000,
      callbacks: { onEvent: () => {}, onClose: () => {} },
      isCurrent
    })
    await readyWaitEntered
    connection.simulateDisconnect()
    releaseReady()

    await expect(racingSub).rejects.toMatchObject({ code: 'runtime_unavailable' })
    expect(harness.sharedSubscribes).not.toHaveBeenCalled()
  })

  it('falls back on transient probe errors preserving WSL, shared-host, and SSH capabilities while keeping legacy methods and terminal errors fail-closed', async () => {
    // oxlint-disable-next-line typescript/consistent-type-assertions -- SAFETY: desktopRuntimeClientCapabilities and sharedHostEnvironment read name and offer fields.
    const stubSharedHost = {
      name: 'teammate',
      offer: {
        deviceId: 'dev-share',
        endpoint: 'ws://share-host-1:4100',
        publicKeyB64: 'pk-share',
        deviceToken: 'tok-share',
        relay: {
          cellUrl: 'https://relay.example',
          relayHostId: 'host-share',
          inviteToken: 'inv-share'
        }
      }
    } as unknown as SharedHost
    setSharedHosts({
      host: (id) => (id === 'share-host-1' ? stubSharedHost : null),
      environmentIds: () => ['share-host-1'],
      keptEnvironmentIds: () => ['share-host-1'],
      ready: () => Promise.resolve()
    })

    const cases = [
      {
        id: 'wsl:ubuntu',
        method: 'agentSession.subscribe',
        error: new RemoteRuntimeClientError('runtime_timeout', 'probe timed out'),
        expectedCaps: [
          ...ELECTRON_REMOTE_RUNTIME_CLIENT_CAPABILITIES,
          IDLE_PASSIVE_CONTROL_CLIENT_CAPABILITY
        ]
      },
      {
        id: 'share-host-1',
        method: 'orchestration.workerDockSubscribe',
        error: new RemoteRuntimeClientError('runtime_unavailable', 'host temporarily unreachable'),
        expectedCaps: [
          ...ELECTRON_REMOTE_RUNTIME_CLIENT_CAPABILITIES,
          BOTS_SHARE_WORKSPACES_CAPABILITY
        ]
      },
      {
        id: 'env-ssh',
        method: 'agentSession.subscribe',
        error: new RemoteRuntimeClientError('remote_runtime_unavailable', 'dial failed'),
        expectedCaps: ELECTRON_REMOTE_RUNTIME_CLIENT_CAPABILITIES
      }
    ]

    for (const testCase of cases) {
      const environment = makeEnv(testCase.id)
      const generation = getRuntimeEnvironmentTransportGeneration(environment.id)
      harness.dedicatedSubscribes.mockClear()
      harness.oneShotStatus.mockRejectedValueOnce(testCase.error)
      const sub = await subscribeSupportRoutedRuntimeEnvironment({
        userDataPath: '/tmp/user-data',
        environment,
        method: testCase.method,
        params: {},
        timeoutMs: 15_000,
        callbacks: { onEvent: () => {}, onClose: () => {} },
        isCurrent: () => getRuntimeEnvironmentTransportGeneration(environment.id) === generation
      })
      expect(sub.requestId).toBe('dedicated-1')
      expect(harness.dedicatedSubscribes).toHaveBeenCalledTimes(1)
      expect(harness.dedicatedSubscribes.mock.calls[0]?.[5]?.clientCapabilities).toEqual(
        testCase.expectedCaps
      )
    }

    // Legacy shared-control subscription stays fail-closed on transient probe failure.
    const legacyEnv = makeEnv('env-legacy-sub')
    const legacyGen = getRuntimeEnvironmentTransportGeneration(legacyEnv.id)
    harness.dedicatedSubscribes.mockClear()
    harness.oneShotStatus.mockRejectedValueOnce(
      new RemoteRuntimeClientError('runtime_timeout', 'probe timed out')
    )
    await expect(
      subscribeSupportRoutedRuntimeEnvironment({
        userDataPath: '/tmp/user-data',
        environment: legacyEnv,
        method: 'session.tabs.subscribeAll',
        params: {},
        timeoutMs: 15_000,
        callbacks: { onEvent: () => {}, onClose: () => {} },
        isCurrent: () => getRuntimeEnvironmentTransportGeneration(legacyEnv.id) === legacyGen
      })
    ).rejects.toMatchObject({ code: 'runtime_timeout' })
    expect(harness.dedicatedSubscribes).not.toHaveBeenCalled()

    // Terminal errors never fall back to dedicated transport.
    for (const code of [
      'unauthorized',
      'forbidden',
      'runtime_environment_changed',
      'protocol_version_mismatch'
    ]) {
      const terminalEnv = makeEnv(`env-${code}`)
      const termGen = getRuntimeEnvironmentTransportGeneration(terminalEnv.id)
      harness.oneShotStatus.mockResolvedValueOnce({
        ok: false as const,
        id: 'status-err',
        error: { code, message: `refused: ${code}` }
      })
      await expect(
        subscribeSupportRoutedRuntimeEnvironment({
          userDataPath: '/tmp/user-data',
          environment: terminalEnv,
          method: 'agentSession.subscribe',
          params: { sessionId: 'sess-term' },
          timeoutMs: 15_000,
          callbacks: { onEvent: () => {}, onClose: () => {} },
          isCurrent: () => getRuntimeEnvironmentTransportGeneration(terminalEnv.id) === termGen
        })
      ).rejects.toMatchObject({ code })
    }
    expect(harness.dedicatedSubscribes).not.toHaveBeenCalled()
  })
})
