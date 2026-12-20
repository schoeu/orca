import { afterEach, describe, expect, it, vi } from 'vitest'
import type { AgentSessionSubscribeEvent } from '../../../../../../shared/agent-session/agent-session-wire'
import {
  CLAUDE_STRUCTURED_AGENT_SESSION_RUNTIME_CAPABILITY,
  STRUCTURED_AGENT_SESSION_RUNTIME_CAPABILITY
} from '../../../../../../shared/agent-session/capabilities/agent-session-runtime-capabilities'
import { RUNTIME_RPC_REPLY_TOO_LARGE_CODE } from '../../../../../../shared/remote-runtime/rpc/runtime-rpc-staged-reply'
import { setStructuredAgentSessionHost } from '../../../../../native-chat/agent-session-wire/host/structured-agent-session-registry'
import { AgentSessionSubscribers } from '../../../../../native-chat/agent-session-wire/publication/subscribers/structured-agent-session-subscribers'
import { RuntimeSubscriptionRegistry } from '../../../../client/runtime-subscription-registry'
import type { RpcResponse } from '../../../core'
import {
  limitRuntimeRpcReplySize,
  releaseEndedReplyStream
} from '../../../server/runtime-rpc-reply-size-limit'
import { STRUCTURED_AGENT_SESSION_METHODS } from '../structured-agent-session'
import { dispatcher, hostStub } from '../protocol/structured-agent-session-rpc.test-fixture'
import { request } from '../protocol/structured-agent-session-rpc-client.test-fixture'

const CAPS = [
  STRUCTURED_AGENT_SESSION_RUNTIME_CAPABILITY,
  CLAUDE_STRUCTURED_AGENT_SESSION_RUNTIME_CAPABILITY
]

function runtimeWithRealRegistry(
  registry: RuntimeSubscriptionRegistry,
  ensureHost: () => Promise<void>
) {
  return {
    ensureStructuredAgentSessionHost: vi.fn(ensureHost),
    registerSubscriptionCleanup: registry.register.bind(registry),
    registerOwnedSubscriptionCleanup: registry.registerOwned.bind(registry),
    cleanupSubscription: registry.cleanup.bind(registry),
    cleanupSubscriptionsByPrefix: registry.cleanupByPrefix.bind(registry),
    releaseSubscriptionByRequest: registry.releaseByRequest.bind(registry)
  }
}

/** Wires a dispatch call through the exact same per-request abort and reply-size-limit pipeline as RuntimeRpcDeviceDispatch. */
function dispatchWithReplyLimit(
  rpc: ReturnType<typeof dispatcher>,
  rpcRequest: ReturnType<typeof request> & { id: string },
  connectionId: string,
  sent: RpcResponse[]
) {
  const requestAbort = new AbortController()
  const boundedReply = limitRuntimeRpcReplySize(
    rpcRequest.id,
    (raw) => sent.push(JSON.parse(raw)),
    (id, code, message) => ({
      id,
      ok: false,
      error: { code, message },
      _meta: { runtimeId: 'rt-1' }
    })
  )
  return {
    requestAbort,
    done: rpc.dispatchStreamingObjects(
      rpcRequest,
      (response) => {
        const whole = boundedReply(JSON.stringify(response))
        const ended =
          response.ok &&
          typeof response.result === 'object' &&
          response.result !== null &&
          'type' in response.result &&
          response.result.type === 'end'
        releaseEndedReplyStream(null, whole, response, ended, () => requestAbort.abort())
      },
      {
        connectionId,
        clientKind: 'runtime',
        clientCapabilities: CAPS,
        signal: requestAbort.signal
      }
    )
  }
}

afterEach(() => {
  setStructuredAgentSessionHost(null)
})

describe('agentSession.subscribe shared-control lifecycle on real subscription registry', () => {
  it('cancels a pending subscribe during lazy host installation while a real sibling stream keeps receiving events', async () => {
    const registry = new RuntimeSubscriptionRegistry()
    const installedHost = hostStub()
    const liveEmitters = new Map<string, (event: AgentSessionSubscribeEvent) => void>()
    const liveDisposes = new Map<string, ReturnType<typeof vi.fn>>()
    vi.spyOn(installedHost, 'subscribe').mockImplementation(async (args) => {
      liveEmitters.set(args.id, args.emit)
      const dispose = vi.fn(() => {
        liveEmitters.delete(args.id)
      })
      liveDisposes.set(args.id, dispose)
      return dispose
    })

    // Open a real sibling stream through the dispatcher so its key uses the real agentSession: prefix.
    setStructuredAgentSessionHost(installedHost)
    const siblingFrames: RpcResponse[] = []
    const siblingRuntime = runtimeWithRealRegistry(registry, async () => {})
    const siblingRpc = dispatcher(siblingRuntime, STRUCTURED_AGENT_SESSION_METHODS)
    await dispatchWithReplyLimit(
      siblingRpc,
      { ...request('agentSession.subscribe', { sessionId: 'sess-pending' }), id: 'req-sibling' },
      'conn-1',
      siblingFrames
    ).done
    expect(liveEmitters.has('agentSession:conn-1:sess-pending:req-sibling')).toBe(true)

    // Now clear the host to simulate lazy host installation for a second subscribe on the same connection/session.
    setStructuredAgentSessionHost(null)
    let installEntered!: () => void
    const enteredPromise = new Promise<void>((resolve) => {
      installEntered = resolve
    })
    let finishInstall!: () => void
    const installGate = new Promise<void>((resolve) => {
      finishInstall = resolve
    })
    const subscribeSpy = vi.spyOn(installedHost, 'subscribe')
    subscribeSpy.mockClear()
    const pendingRuntime = runtimeWithRealRegistry(registry, async () => {
      installEntered()
      await installGate
      setStructuredAgentSessionHost(installedHost)
    })
    const pendingRpc = dispatcher(pendingRuntime, STRUCTURED_AGENT_SESSION_METHODS)
    const versionBefore = registry.getRegistrationVersion()
    const subscribePromise = dispatchWithReplyLimit(
      pendingRpc,
      { ...request('agentSession.subscribe', { sessionId: 'sess-pending' }), id: 'req-sub-1' },
      'conn-1',
      []
    ).done

    await enteredPromise
    expect(registry.getRegistrationVersion()).toBe(versionBefore + 1)

    const unsubReplies: string[] = []
    await pendingRpc.dispatchStreaming(
      {
        ...request('agentSession.unsubscribe', {
          sessionId: 'sess-pending',
          subscriptionId: 'req-sub-1'
        }),
        id: 'req-unsub-1'
      },
      (raw) => unsubReplies.push(raw),
      { connectionId: 'conn-1', clientKind: 'runtime', clientCapabilities: CAPS }
    )
    expect(unsubReplies[0]).toContain('"ok":false')
    expect(unsubReplies[0]).toContain('structured_agent_session_unsupported')

    finishInstall()
    await subscribePromise
    expect(subscribeSpy).not.toHaveBeenCalled()

    // Real sibling stream on the same connection and session must remain active and receive events.
    // oxlint-disable-next-line typescript/consistent-type-assertions -- SAFETY: tests event passthrough on live sibling emitter.
    liveEmitters.get('agentSession:conn-1:sess-pending:req-sibling')?.({ type: 'ping' } as never)
    expect(siblingFrames).toHaveLength(1)
    expect(liveDisposes.get('agentSession:conn-1:sess-pending:req-sibling')).not.toHaveBeenCalled()
  })

  it('releases bound registrations on install failure, post-install subscribe failure, and synchronous oversize first frame while keeping real siblings alive', async () => {
    const registry = new RuntimeSubscriptionRegistry()
    const host = hostStub()
    const emitters = new Map<string, (event: AgentSessionSubscribeEvent) => void>()
    const disposes = new Map<string, ReturnType<typeof vi.fn>>()
    vi.spyOn(host, 'subscribe').mockImplementation(async (args) => {
      emitters.set(args.id, args.emit)
      const dispose = vi.fn(() => {
        emitters.delete(args.id)
      })
      disposes.set(args.id, dispose)
      return dispose
    })

    // Open a real sibling stream through the dispatcher.
    setStructuredAgentSessionHost(host)
    const subRuntime = runtimeWithRealRegistry(registry, async () => {})
    const subRpc = dispatcher(subRuntime, STRUCTURED_AGENT_SESSION_METHODS)
    const siblingFrames: RpcResponse[] = []
    await dispatchWithReplyLimit(
      subRpc,
      { ...request('agentSession.subscribe', { sessionId: 'sess-lifecycle' }), id: 'req-sibling' },
      'conn-1',
      siblingFrames
    ).done

    // 1. Failure during lazy host installation releases the pending registry binding.
    setStructuredAgentSessionHost(null)
    let installEntered!: () => void
    const installEnteredPromise = new Promise<void>((resolve) => {
      installEntered = resolve
    })
    let failInstall!: (error: Error) => void
    const installGate = new Promise<void>((_resolve, reject) => {
      failInstall = reject
    })
    const installRpc = dispatcher(
      runtimeWithRealRegistry(registry, () => {
        installEntered()
        return installGate
      }),
      STRUCTURED_AGENT_SESSION_METHODS
    )
    const installFrames: RpcResponse[] = []
    const versionBeforeInstall = registry.getRegistrationVersion()
    const installSub = dispatchWithReplyLimit(
      installRpc,
      {
        ...request('agentSession.subscribe', { sessionId: 'sess-lifecycle' }),
        id: 'req-install-fail'
      },
      'conn-1',
      installFrames
    ).done

    await installEnteredPromise
    expect(registry.getRegistrationVersion()).toBe(versionBeforeInstall + 1)
    failInstall(new Error('install failed'))
    await installSub
    expect(installFrames[0]).toMatchObject({ ok: false })
    const cleanupSpy = vi.spyOn(registry, 'cleanupAndWait')
    registry.releaseByRequest('conn-1', 'req-install-fail')
    expect(cleanupSpy).not.toHaveBeenCalled()

    // 2. Failure inside host.subscribe releases the bound entry without affecting the real sibling.
    setStructuredAgentSessionHost(host)
    vi.spyOn(host, 'subscribe').mockImplementationOnce(async () => {
      throw new Error('conversation missing')
    })
    const subFailFrames: RpcResponse[] = []
    await dispatchWithReplyLimit(
      subRpc,
      { ...request('agentSession.subscribe', { sessionId: 'sess-lifecycle' }), id: 'req-sub-fail' },
      'conn-1',
      subFailFrames
    ).done
    expect(subFailFrames[0]).toMatchObject({ ok: false })
    expect(cleanupSpy).toHaveBeenCalledWith('agentSession:conn-1:sess-lifecycle:req-sub-fail')
    cleanupSpy.mockClear()
    registry.releaseByRequest('conn-1', 'req-sub-fail')
    expect(cleanupSpy).not.toHaveBeenCalled()

    // 3. Synchronous oversize (> 4 MiB) first frame during host.subscribe triggers real reply-size-limit
    // termination, immediately disposes the oversized subscriber, and leaves the real sibling delivering.
    const oversizeDisposed = vi.fn()
    vi.spyOn(host, 'subscribe').mockImplementationOnce(async (args) => {
      // oxlint-disable-next-line typescript/consistent-type-assertions -- SAFETY: tests > 4 MiB wire payload through limitRuntimeRpcReplySize.
      const oversizeEvent = { type: 'status', payload: 'x'.repeat(5 * 1024 * 1024) } as never
      args.emit(oversizeEvent)
      return oversizeDisposed
    })
    const oversizeFrames: RpcResponse[] = []
    await dispatchWithReplyLimit(
      subRpc,
      { ...request('agentSession.subscribe', { sessionId: 'sess-lifecycle' }), id: 'req-oversize' },
      'conn-1',
      oversizeFrames
    ).done
    expect(oversizeFrames).toHaveLength(1)
    expect(oversizeFrames[0]).toMatchObject({
      ok: false,
      error: { code: RUNTIME_RPC_REPLY_TOO_LARGE_CODE }
    })
    expect(oversizeDisposed).toHaveBeenCalledTimes(1)
    cleanupSpy.mockClear()
    registry.releaseByRequest('conn-1', 'req-oversize')
    expect(cleanupSpy).not.toHaveBeenCalled()

    // Sibling stream still receives frames cleanly.
    // oxlint-disable-next-line typescript/consistent-type-assertions -- SAFETY: tests event passthrough on live sibling emitter.
    emitters.get('agentSession:conn-1:sess-lifecycle:req-sibling')?.({
      type: 'still-alive'
    } as never)
    expect(siblingFrames).toHaveLength(1)
    expect(disposes.get('agentSession:conn-1:sess-lifecycle:req-sibling')).not.toHaveBeenCalled()
  })

  it('scopes reply-limit stream abort to the failing request so a reused request id never kills its replacement (T4) and guards late subscriber disposers', async () => {
    const registry = new RuntimeSubscriptionRegistry()
    const host = hostStub()
    const emitters: ((event: AgentSessionSubscribeEvent) => void)[] = []
    const disposes: ReturnType<typeof vi.fn>[] = []
    vi.spyOn(host, 'subscribe').mockImplementation(async (args) => {
      emitters.push(args.emit)
      const dispose = vi.fn()
      disposes.push(dispose)
      return dispose
    })
    setStructuredAgentSessionHost(host)
    const rpc = dispatcher(
      runtimeWithRealRegistry(registry, async () => {}),
      STRUCTURED_AGENT_SESSION_METHODS
    )

    // Dispatch A and replacement B on the SAME (connectionId, requestId), each with its own per-dispatch AbortController.
    const framesA: RpcResponse[] = []
    const framesB: RpcResponse[] = []
    await dispatchWithReplyLimit(
      rpc,
      { ...request('agentSession.subscribe', { sessionId: 'sess-reuse' }), id: 'req-reused' },
      'conn-1',
      framesA
    ).done
    await dispatchWithReplyLimit(
      rpc,
      { ...request('agentSession.subscribe', { sessionId: 'sess-reuse' }), id: 'req-reused' },
      'conn-1',
      framesB
    ).done

    // Trigger a late oversize frame on A's emitter: A must terminate via its private abort while B stays live.
    // oxlint-disable-next-line typescript/consistent-type-assertions -- SAFETY: tests > 4 MiB wire payload on stale emitter A.
    const lateOversizeEvent = { type: 'status', payload: 'y'.repeat(5 * 1024 * 1024) } as never
    emitters[0]?.(lateOversizeEvent)
    expect(framesA[0]).toMatchObject({
      ok: false,
      error: { code: RUNTIME_RPC_REPLY_TOO_LARGE_CODE }
    })
    expect(disposes[0]).toHaveBeenCalledTimes(1)
    expect(disposes[1]).not.toHaveBeenCalled()

    // oxlint-disable-next-line typescript/consistent-type-assertions -- SAFETY: tests event passthrough on surviving emitter B.
    emitters[1]?.({ type: 'after-a-failed' } as never)
    expect(framesB).toHaveLength(1)

    // Also guard same-id re-entry inside AgentSessionSubscribers against a late disposer from A.
    const subscribers = new AgentSessionSubscribers()
    const journal = {
      cursor: () => ({ epoch: 'e1', sequence: 0 }),
      snapshot: () => ({
        sessionId: 'sess-reenter',
        epoch: 'e1',
        fence: 1,
        direction: 'latest' as const,
        items: [],
        removedItemIds: [],
        submissions: [],
        window: { oldest: null, newest: null, nextCursor: { epoch: 'e1', sequence: 0 } },
        hasOlder: false,
        hasNewer: false
      })
    }
    const emitA = vi.fn()
    const emitB = vi.fn()
    const disposeA = subscribers.open({
      id: 'same-id',
      sessionId: 'sess-reenter',
      emit: emitA,
      // oxlint-disable-next-line typescript/consistent-type-assertions -- SAFETY: open reads only cursor() synchronously before async delivery.
      journal: journal as never,
      fence: 1
    })
    const disposeB = subscribers.open({
      id: 'same-id',
      sessionId: 'sess-reenter',
      emit: emitB,
      // oxlint-disable-next-line typescript/consistent-type-assertions -- SAFETY: open reads only cursor() synchronously before async delivery.
      journal: journal as never,
      fence: 1
    })

    disposeA()
    expect(subscribers.subscriberCount('sess-reenter')).toBe(1)
    expect(emitB).not.toHaveBeenCalledWith({ type: 'end' })

    disposeB()
    expect(subscribers.subscriberCount('sess-reenter')).toBe(0)
  })
})
