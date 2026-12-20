// A relayed stream (one naming a paired machine's own host) rides a binary channel or not at all:
// a channel stream ends with its socket, so a reconnect never resends it past the relay check.
import { describe, expect, it, vi } from 'vitest'
import { RemoteRuntimeSharedControlConnection } from './remote-runtime-shared-control-connection'
import { getCleanupRequest } from './remote-runtime-shared-control-protocol'
import { closeSharedControlSocket } from './remote-runtime-shared-control-socket-close'
import { handleSharedControlSubscriptionResponse } from './remote-runtime-shared-control-state'
import {
  closeSharedControlLogicalSubscription,
  replaySharedControlSubscriptions
} from '../requests/remote-runtime-shared-control-subscriptions'
import { closeSharedControlConnectionSubscription } from '../requests/remote-runtime-shared-control-subscription-close'
import { SharedControlRetiredRequestIds } from '../requests/remote-runtime-shared-control-retired-request-ids'
import type { SharedControlLogicalSubscription } from './remote-runtime-shared-control-types'

const pairing = {
  endpoint: 'ws://127.0.0.1:9',
  hostPublicKeyB64: 'k',
  credential: { kind: 'token' as const, deviceToken: 't' }
}
const callbacks = { onResponse: () => {}, onError: () => {} }

function logicalSubscription(
  overrides: Partial<SharedControlLogicalSubscription<unknown>> & {
    requestId: string
    method: string
    params: unknown
  }
): SharedControlLogicalSubscription<unknown> {
  return {
    retainedParamsBytes: 0,
    callbacks,
    sent: true,
    closed: false,
    closeAfterReady: false,
    remoteSubscriptionId: null,
    ...overrides
  }
}

describe('relayed shared-control streams', () => {
  it('refuses a relayed stream on a connection without binary channels, before any socket', async () => {
    const connection = new RemoteRuntimeSharedControlConnection(pairing, { binaryChannels: false })
    try {
      await expect(
        connection.subscribe('terminal.multiplex', {}, 1_000, callbacks, undefined, {
          binaryChannel: true,
          executionHost: 'runtime:wsl-ubuntu'
        })
      ).rejects.toMatchObject({ code: 'remote_runtime_unavailable' })
      expect(connection.getDiagnostics().state).not.toBe('ready')
    } finally {
      connection.close()
    }
  })

  it('never replays a relayed channel stream on a reconnect', () => {
    const stream = {
      requestId: 'relayed',
      method: 'terminal.multiplex',
      params: {},
      retainedParamsBytes: 0,
      callbacks,
      sent: true,
      closed: false,
      closeAfterReady: false,
      remoteSubscriptionId: null,
      binaryChannel: 4,
      executionHost: 'runtime:wsl-ubuntu'
    } satisfies SharedControlLogicalSubscription<unknown>
    const resent: string[] = []
    replaySharedControlSubscriptions({
      subscriptions: new Map([[stream.requestId, stream]]),
      send: (subscription) => resent.push(subscription.requestId)
    })
    expect(resent).toEqual([])
  })

  it('notifies onClose when a binary-channel stream ends with an ok:false response', () => {
    const onResponse = vi.fn()
    const onClose = vi.fn()
    const stream: SharedControlLogicalSubscription<unknown> = {
      requestId: 'relayed-refused',
      method: 'runtime.clientEvents.subscribe',
      params: {},
      retainedParamsBytes: 0,
      callbacks: { onResponse, onError: () => {}, onClose },
      sent: true,
      closed: false,
      closeAfterReady: false,
      remoteSubscriptionId: null,
      binaryChannel: 7,
      executionHost: 'runtime:wsl-ubuntu'
    }
    const subscriptions = new Map([[stream.requestId, stream]])
    handleSharedControlSubscriptionResponse(subscriptions, stream, {
      id: stream.requestId,
      ok: false,
      error: { code: 'remote_runtime_unavailable', message: 'WSL host stopped' }
    })
    expect(onResponse).toHaveBeenCalledTimes(1)
    expect(onClose).toHaveBeenCalledTimes(1)
    expect(stream.closed).toBe(true)
    expect(subscriptions.size).toBe(0)
  })

  it('builds frame-scoped text cleanup for shared-control transcript/dock streams and skips text cleanup when a binary channel owns the stream', () => {
    expect(
      getCleanupRequest(
        logicalSubscription({
          requestId: 'req-transcript-1',
          method: 'agentSession.subscribe',
          params: { sessionId: 'sess-1' }
        })
      )
    ).toEqual({
      method: 'agentSession.unsubscribe',
      params: { sessionId: 'sess-1', subscriptionId: 'req-transcript-1' }
    })
    expect(
      getCleanupRequest(
        logicalSubscription({
          requestId: 'req-dock-1',
          method: 'orchestration.workerDockSubscribe',
          params: { party: 'session:sess-1' }
        })
      )
    ).toEqual({
      method: 'orchestration.workerApprovalsUnsubscribe',
      params: { subscriptionId: 'req-dock-1' }
    })
    expect(
      getCleanupRequest(
        logicalSubscription({
          requestId: 'req-channel-1',
          method: 'agentSession.subscribe',
          params: { sessionId: 'sess-1' },
          binaryChannel: 4
        })
      )
    ).toBeNull()
  })

  it('never replays or sends ghost unsubscribe for unsent socket-scoped streams, and closes sent streams once on socket close or ok:false', () => {
    const unsent = logicalSubscription({
      requestId: 'req-unsent',
      method: 'agentSession.subscribe',
      params: { sessionId: 'sess-2', cursor: { epoch: 'e1', sequence: 10 } },
      sent: false
    })
    const unsentMap = new Map([[unsent.requestId, unsent]])
    const replayed: string[] = []
    replaySharedControlSubscriptions({
      subscriptions: unsentMap,
      send: (subscription) => replayed.push(subscription.requestId),
      tagReplayedResponses: true
    })
    expect(replayed).toEqual([])
    expect(unsent.pendingReplayTag).toBeUndefined()

    const cleanupRequests: unknown[] = []
    closeSharedControlLogicalSubscription({
      subscriptions: unsentMap,
      subscription: unsent,
      request: (reqMethod, reqParams) => cleanupRequests.push({ reqMethod, reqParams })
    })
    expect(cleanupRequests).toEqual([])
    expect(unsent.closed).toBe(true)
    expect(unsentMap.size).toBe(0)

    const onClose = vi.fn()
    const sentDock = logicalSubscription({
      requestId: 'req-dock-sent',
      method: 'orchestration.workerDockSubscribe',
      params: { party: 'session:sess-2' },
      callbacks: { onResponse: () => {}, onError: () => {}, onClose }
    })
    const subscriptions = new Map([[sentDock.requestId, sentDock]])
    const notifyEnded = closeSharedControlSocket({
      reportClose: () => {},
      state: 'ready',
      channel: null,
      pendingRequests: new Map(),
      subscriptions,
      readyWaiters: [],
      lastClose: null,
      clearReadinessTimer: () => {}
    })
    expect(subscriptions.size).toBe(0)
    expect(sentDock.closed).toBe(true)
    notifyEnded()
    expect(onClose).toHaveBeenCalledTimes(1)

    const onErrorClose = vi.fn()
    const refusedTranscript = logicalSubscription({
      requestId: 'req-transcript-refused',
      method: 'agentSession.subscribe',
      params: { sessionId: 'sess-2' },
      callbacks: { onResponse: () => {}, onError: () => {}, onClose: onErrorClose }
    })
    const refusedMap = new Map([[refusedTranscript.requestId, refusedTranscript]])
    handleSharedControlSubscriptionResponse(refusedMap, refusedTranscript, {
      id: refusedTranscript.requestId,
      ok: false,
      error: { code: 'not_found', message: 'Session unavailable' }
    })
    expect(refusedTranscript.closed).toBe(true)
    expect(refusedMap.size).toBe(0)
    expect(onErrorClose).toHaveBeenCalledTimes(1)
  })

  it('immediately finishes and retires binary-channel subscriptions on close without entering closeAfterReady or sending text unsubscribe (T5)', () => {
    const subscriptions = new Map<string, SharedControlLogicalSubscription<unknown>>()
    const retiredRequestIds = new SharedControlRetiredRequestIds()
    const sentPayloads: unknown[] = []
    for (const method of [
      'files.watch',
      'accounts.subscribe',
      'notifications.subscribe',
      'runtime.clientEvents.subscribe'
    ]) {
      const requestId = `req-bin-${method}`
      const sub = logicalSubscription({
        requestId,
        method,
        params: {},
        binaryChannel: 9,
        sent: true,
        remoteSubscriptionId: null
      })
      subscriptions.set(requestId, sub)
      closeSharedControlConnectionSubscription({
        subscriptions,
        retiredRequestIds,
        requestId,
        deviceToken: 'tok-1',
        send: (payload) => {
          sentPayloads.push(payload)
          return true
        }
      })
      expect(sub.closed).toBe(true)
      expect(sub.closeAfterReady).toBe(false)
      expect(subscriptions.has(requestId)).toBe(false)
      expect(retiredRequestIds.has(requestId)).toBe(true)
    }
    expect(sentPayloads).toEqual([])
  })
})
