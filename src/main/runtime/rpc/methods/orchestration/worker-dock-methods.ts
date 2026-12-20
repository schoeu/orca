import {
  WorkerDockSubscribe,
  WorkerDockRead,
  WorkerDockAcknowledge,
  WorkerDockResultRead,
  WorkerDockStop
} from '../../../../../shared/orchestration/dock/worker-dock'
import {
  defineOrchestrationMethod,
  defineOrchestrationStreamingMethod
} from './access/orchestration-method-access'
import {
  readWorkerDock,
  acknowledgeWorkerDock,
  readWorkerDockResult,
  workerDockSession
} from '../../../orchestration/dock/worker-dock-read'
import {
  refreshWorkerDockActivity,
  workerDockActivitySource
} from '../../../orchestration/dock/worker-dock-activity'
import {
  refreshWorkerDockElsewhereActivity,
  releaseWorkerDockElsewhereActivity,
  workerDockElsewhereActivitySource
} from '../../../orchestration/dock/worker-dock-elsewhere-activity'
import { subscribeWorkerDock } from '../../../orchestration/dock/worker-dock-stream'
import { stopWorkerAndHelpers } from './worker/worker-stop'
import { OrchestrationError } from '../../../orchestration/orchestration-error'
import { isPersonCaller } from './access/worker-approval-access'
import type { RpcContext } from '../../core'

/** Clear and Stop are the person's: this computer's Orca window, or a paired window or phone that
 *  says it is one. The orca CLI, agents and a paired Orca's forwarded calls are refused. */
function requireOwner({ ctx }: { ctx: RpcContext }): void {
  if (!isPersonCaller(ctx)) {
    throw new OrchestrationError(
      'owner_required',
      'Use Orca to clear or stop workers in this dock.'
    )
  }
}

let sequence = 0
export const ORCHESTRATION_WORKER_DOCK_METHODS = [
  defineOrchestrationMethod({
    name: 'orchestration.workerDockRead',
    permission: 'workspace',
    share: 'not-shared',
    access: { kind: 'localOnly', targets: { party: 'party' } },
    params: WorkerDockRead,
    handler: (request, { runtime }) => {
      const db = runtime.getOrchestrationDb()
      const source = workerDockSession(request.party)
      if (request.seed && !db.workerDockSources.needsSeed(source)) {
        return { revision: 0, expired: false, identities: [], rows: [], anchor: null }
      }
      if (!request.seed) {
        refreshWorkerDockActivity(db, request.party, runtime)
      }
      // Other chats' counted ready workers are refreshed on every read, seeds included; the copy
      // is kept only while an open island of this chat watches them.
      try {
        return readWorkerDock(db, request, {
          refreshElsewhere: (ready) => {
            refreshWorkerDockElsewhereActivity(db, source, ready, runtime)
          }
        })
      } finally {
        releaseWorkerDockElsewhereActivity(db, source)
      }
    }
  }),
  defineOrchestrationMethod({
    name: 'orchestration.workerDockAcknowledge',
    permission: 'workspace',
    share: 'not-shared',
    access: { kind: 'localOnly', targets: { party: 'party' }, rule: requireOwner },
    params: WorkerDockAcknowledge,
    handler: (request, { runtime }) => {
      acknowledgeWorkerDock(runtime.getOrchestrationDb(), request)
      return { acknowledged: request.acknowledged }
    }
  }),
  defineOrchestrationMethod({
    name: 'orchestration.workerDockResult',
    permission: 'workspace',
    share: 'not-shared',
    access: { kind: 'localOnly', targets: { party: 'party', dispatch: 'dispatch' } },
    params: WorkerDockResultRead,
    handler: ({ party, dispatch }, { runtime }) =>
      readWorkerDockResult(runtime.getOrchestrationDb(), party, dispatch)
  }),
  defineOrchestrationMethod({
    name: 'orchestration.workerDockStop',
    permission: 'workspace',
    share: 'not-shared',
    access: {
      kind: 'localOnly',
      targets: { party: 'party', dispatch: 'dispatch' },
      rule: requireOwner
    },
    params: WorkerDockStop,
    handler: async ({ party, dispatch }, { runtime, orchestrationMutation }) => {
      const db = runtime.getOrchestrationDb()
      const source = workerDockSession(party)
      if (db.getFederatedDispatch(dispatch)) {
        throw new OrchestrationError(
          'remote_owner_actions_unsupported',
          'Stop or clear this from the computer it runs on.'
        )
      }
      const fact = db.db
        .prepare('SELECT source FROM worker_dock_facts WHERE dispatch_id = ?')
        .get(dispatch)
      if (!fact || fact.source !== source) {
        throw new OrchestrationError(
          'dispatch_not_found',
          'This worker is not part of this source session.'
        )
      }
      // The worker-stop owner: a repeat joins the stop in flight or finds the worker settled.
      return stopWorkerAndHelpers(runtime, dispatch, orchestrationMutation)
    }
  }),
  defineOrchestrationStreamingMethod({
    name: 'orchestration.workerDockSubscribe',
    permission: 'workspace',
    share: 'not-shared',
    access: { kind: 'localOnly', targets: { party: 'party' } },
    params: WorkerDockSubscribe,
    handler: (
      { party, includeRows, currentOnly },
      { runtime, signal, connectionId, requestId },
      emit
    ) =>
      new Promise<void>((resolve, reject) => {
        if (signal?.aborted) {
          resolve()
          return
        }
        const key = `worker-dock:${connectionId ?? 'local'}:${++sequence}`
        let closed = false
        let failed = false
        let emitting = false
        let endEmitted = false
        let stop = (): void => {}
        let release = (): void => {}
        const close = (): void => release()
        const cleanup = (): void => {
          closed = true
          stop()
          signal?.removeEventListener('abort', close)
          // A relay holds a stream's id until its end frame, as crew streams send. Skip emitting
          // an end frame when cleanup ran synchronously from a terminal reply or setup failure.
          if (!failed && !emitting && !endEmitted) {
            endEmitted = true
            emit({ type: 'end' })
          }
          if (!failed) {
            resolve()
          }
        }
        // Register before subscribing so a synchronous oversize first frame (> 4 MiB) or concurrent
        // unsubscribe immediately releases this stream and disposes the returned listener.
        if (typeof runtime.registerOwnedSubscriptionCleanup === 'function') {
          release = runtime.registerOwnedSubscriptionCleanup(
            key,
            cleanup,
            connectionId,
            requestId
          ).releaseIfCurrent
        } else {
          runtime.registerSubscriptionCleanup(key, cleanup, connectionId, requestId)
          release = () => runtime.cleanupSubscription(key)
        }
        signal?.addEventListener('abort', close, { once: true })
        if (signal?.aborted) {
          close()
          return
        }
        try {
          const db = runtime.getOrchestrationDb()
          stop = subscribeWorkerDock(
            db,
            party,
            (frame) => {
              if (closed) {
                return
              }
              emitting = true
              try {
                emit(frame)
              } finally {
                emitting = false
              }
            },
            workerDockActivitySource(db, party, runtime),
            includeRows !== false,
            currentOnly,
            workerDockElsewhereActivitySource(db, workerDockSession(party), runtime)
          )
        } catch (error) {
          failed = true
          close()
          reject(error)
          return
        }
        if (closed) {
          stop()
        }
      })
  })
]
