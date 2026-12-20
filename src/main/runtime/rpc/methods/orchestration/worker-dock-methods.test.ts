import { afterEach, expect, it, vi } from 'vitest'
import { OrchestrationDb } from '../../../orchestration/db/orchestration-db'
import { RuntimeSubscriptionRegistry } from '../../../client/runtime-subscription-registry'
import { testOrcaSessionId } from '../../../../../shared/agent-session/identity/orca-session-address-test-fixture'
import { RUNTIME_RPC_REPLY_TOO_LARGE_CODE } from '../../../../../shared/remote-runtime/rpc/runtime-rpc-staged-reply'
import type { RpcContext, RpcResponse } from '../../core'
import {
  limitRuntimeRpcReplySize,
  releaseEndedReplyStream
} from '../../server/runtime-rpc-reply-size-limit'
import type { RpcCallerIdentity } from '../../callers/rpc-caller-identity'
import { ORCHESTRATION_WORKER_DOCK_METHODS } from './worker-dock-methods'
import {
  ORCHESTRATION_PAIRED_WORKER_DOCK_OWNER_RUNTIME_CAPABILITY,
  ORCHESTRATION_PERSON_APPROVALS_CLIENT_CAPABILITY
} from '../../../../../shared/orchestration/orchestration-runtime-capabilities'
import { RUNTIME_CAPABILITIES } from '../../../../../shared/remote-runtime/protocol/protocol-version'

// The worker's own process is the only fake: fence and settle run on the real database, and each
// stop that got past the fence counts one kill.
const kills = vi.hoisted(() => vi.fn<(dispatchId: string) => void>())
// Holds a stop between its kill and its settle, so a second press arrives while it is in flight.
const processExit = vi.hoisted(() => ({ wait: (): Promise<void> => Promise.resolve() }))
vi.mock('./worker/stop/single-worker-stop', () => ({
  stopSingleWorker: async (
    runtime: { getOrchestrationDb: () => OrchestrationDb },
    dispatchId: string
  ) => {
    const db = runtime.getOrchestrationDb()
    const begun = db.beginWorkerStop(dispatchId, 'epoch_1')
    if (begun.disposition !== 'stopping') {
      return { dispatchId, state: 'stopped', alreadySettled: true, processAction: 'none' }
    }
    kills(dispatchId)
    await processExit.wait()
    db.settleWorkerStop(dispatchId)
    return {
      dispatchId,
      state: 'stopped',
      alreadySettled: false,
      processAction: 'closed_agent_terminal'
    }
  }
}))
vi.mock('./worker/release/worker-bound-terminal-close', () => ({
  closeStoppedWorkerTerminals: async () => {}
}))

const databases: OrchestrationDb[] = []
afterEach(() => {
  processExit.wait = () => Promise.resolve()
  for (const db of databases.splice(0)) {
    db.close()
  }
})

it('refuses stop or acknowledgment from the CLI, an agent, or a paired client that is not a person', async () => {
  const db = new OrchestrationDb(':memory:')
  databases.push(db)
  const callers: (RpcCallerIdentity | undefined)[] = [
    undefined,
    { kind: 'local-cli' },
    { kind: 'paired-device', deviceId: 'paired-desktop' },
    { kind: 'paired-device', deviceId: 'paired-agent', agent: true }
  ]
  const params = {
    party: 'orca_session_id:11111111-1111-4111-8111-111111111111',
    dispatch: 'ctx_unknown',
    requestId: 'stop-request',
    settlements: [],
    acknowledged: true
  }
  for (const caller of callers) {
    // oxlint-disable-next-line typescript/consistent-type-assertions -- SAFETY: these handlers only need the DB after the caller guard.
    const ctx = { runtime: { getOrchestrationDb: () => db }, caller } as RpcContext
    for (const method of ORCHESTRATION_WORKER_DOCK_METHODS) {
      if (
        method.name === 'orchestration.workerDockStop' ||
        method.name === 'orchestration.workerDockAcknowledge'
      ) {
        await expect(async () => method.handler(params, ctx)).rejects.toMatchObject({
          code: 'owner_required'
        })
      }
    }
  }
})

type OwnerParams = {
  party: string
  dispatch: string
  requestId: string
  settlements: { dispatchId: string; settlement: string }[]
  acknowledged: boolean
}

const ownerParams: OwnerParams = {
  party: 'orca_session_id:11111111-1111-4111-8111-111111111111',
  dispatch: 'ctx_unknown',
  requestId: 'stop-request',
  settlements: [],
  acknowledged: true
}

/** Runs a dock owner action as the given caller. */
async function ownerAction(
  name: 'orchestration.workerDockAcknowledge' | 'orchestration.workerDockStop',
  ctx: RpcContext,
  params: OwnerParams = ownerParams
): Promise<unknown> {
  for (const method of ORCHESTRATION_WORKER_DOCK_METHODS) {
    if (method.name === 'orchestration.workerDockAcknowledge' && method.name === name) {
      return method.handler(params, ctx)
    }
    if (method.name === 'orchestration.workerDockStop' && method.name === name) {
      return method.handler(params, ctx)
    }
  }
  throw new Error(name)
}

function ownerContext(db: OrchestrationDb, ctx: Partial<RpcContext>): RpcContext {
  // oxlint-disable-next-line typescript/consistent-type-assertions -- SAFETY: these handlers only need the DB after the caller guard.
  return { runtime: { getOrchestrationDb: () => db }, ...ctx } as RpcContext
}

it('lets a person on a paired window or phone Clear and Stop from the dock', async () => {
  const db = new OrchestrationDb(':memory:')
  databases.push(db)
  const people: Partial<RpcContext>[] = [
    {
      caller: { kind: 'paired-device', deviceId: 'paired-desktop' },
      clientCapabilities: [ORCHESTRATION_PERSON_APPROVALS_CLIENT_CAPABILITY]
    },
    {
      caller: { kind: 'paired-device', deviceId: 'paired-phone' },
      clientKind: 'mobile'
    }
  ]
  for (const person of people) {
    const ctx = ownerContext(db, person)
    await expect(ownerAction('orchestration.workerDockAcknowledge', ctx)).resolves.toEqual({
      acknowledged: true
    })
    // Past the owner check: the unknown worker is what refuses it.
    await expect(ownerAction('orchestration.workerDockStop', ctx)).rejects.toMatchObject({
      code: 'dispatch_not_found'
    })
  }
})

it("refuses an agent's or a paired Orca's call even when it says it is a person's window", async () => {
  const db = new OrchestrationDb(':memory:')
  databases.push(db)
  const agents: Partial<RpcContext>[] = [
    {
      caller: { kind: 'paired-device', deviceId: 'paired-agent', agent: true },
      clientCapabilities: [ORCHESTRATION_PERSON_APPROVALS_CLIENT_CAPABILITY]
    },
    {
      caller: { kind: 'paired-device', deviceId: 'paired-orca' },
      clientCapabilities: [ORCHESTRATION_PERSON_APPROVALS_CLIENT_CAPABILITY],
      // oxlint-disable-next-line typescript/consistent-type-assertions -- SAFETY: only its presence is read.
      orchestrationCaller: {} as RpcContext['orchestrationCaller']
    }
  ]
  for (const agent of agents) {
    const ctx = ownerContext(db, agent)
    for (const name of [
      'orchestration.workerDockAcknowledge',
      'orchestration.workerDockStop'
    ] as const) {
      await expect(ownerAction(name, ctx)).rejects.toMatchObject({
        code: 'owner_required'
      })
    }
  }
})

it('tells paired clients it takes Clear and Stop from a person on them', () => {
  expect(RUNTIME_CAPABILITIES).toContain(ORCHESTRATION_PAIRED_WORKER_DOCK_OWNER_RUNTIME_CAPABILITY)
})

it("refuses a paired person's Clear and Stop of a worker that runs on another computer", async () => {
  const db = new OrchestrationDb(':memory:')
  databases.push(db)
  vi.spyOn(db, 'getFederatedDispatch').mockReturnValue(
    // oxlint-disable-next-line typescript/consistent-type-assertions -- SAFETY: the handlers only test that a row exists.
    {} as ReturnType<OrchestrationDb['getFederatedDispatch']>
  )
  const ctx = ownerContext(db, {
    caller: { kind: 'paired-device', deviceId: 'paired-desktop' },
    clientCapabilities: [ORCHESTRATION_PERSON_APPROVALS_CLIENT_CAPABILITY]
  })
  const params = {
    ...ownerParams,
    settlements: [{ dispatchId: 'ctx_unknown', settlement: 'settlement-1' }]
  }
  for (const name of [
    'orchestration.workerDockAcknowledge',
    'orchestration.workerDockStop'
  ] as const) {
    await expect(ownerAction(name, ctx, params)).rejects.toMatchObject({
      code: 'remote_owner_actions_unsupported'
    })
  }
})

it('stops a worker once for a double-clicked and then retried dock Stop', async () => {
  const db = new OrchestrationDb(':memory:')
  databases.push(db)
  const task = db.createTask({ runId: 'run_legacy_local', spec: 'Verify journal writes' })
  const { dispatch } = db.createStartingWorkerDispatch({
    creator: { kind: 'system' },
    maxDepth: 10,
    taskId: task.id,
    startOptions: { agent: 'codex' }
  })
  db.db
    .prepare(
      "UPDATE dispatch_contexts SET creator_orca_session_id = '11111111-1111-4111-8111-111111111111' WHERE id = ?"
    )
    .run(dispatch.id)
  db.db
    .prepare("UPDATE worker_dispatches SET state = 'ready' WHERE dispatch_id = ?")
    .run(dispatch.id)
  const ctx = ownerContext(db, {
    caller: { kind: 'paired-device', deviceId: 'paired-phone' },
    clientKind: 'mobile'
  })
  const press = (requestId: string) =>
    ownerAction('orchestration.workerDockStop', ctx, {
      ...ownerParams,
      dispatch: dispatch.id,
      requestId
    })

  let exit!: () => void
  processExit.wait = () => new Promise<void>((resolve) => (exit = resolve))
  const presses = Promise.all([press('click-1'), press('click-2')])
  await vi.waitFor(() => expect(kills).toHaveBeenCalled())
  exit()
  const [first, second] = await presses
  const retried = await press('click-1')

  expect(kills).toHaveBeenCalledTimes(1)
  expect(first).toMatchObject({ state: 'stopped', alreadySettled: false })
  expect(second).toBe(first)
  expect(retried).toMatchObject({ state: 'stopped', alreadySettled: true })
  expect(db.getWorkerDispatch(dispatch.id)?.state).toBe('stopped')
})

it('releases workerDockSubscribe immediately when its synchronous initial snapshot exceeds the 4 MiB reply limit while keeping sibling dock streams alive (R6)', async () => {
  const db = new OrchestrationDb(':memory:')
  databases.push(db)
  const party = 'orca_session_id:22222222-2222-4222-8222-222222222222'
  const siblingParty = 'orca_session_id:33333333-3333-4333-8333-333333333333'
  const bigTask = db.createTask({ runId: 'run_legacy_local', spec: 'Oversize dock snapshot' })
  db.db
    .prepare('UPDATE tasks SET task_title = ? WHERE id = ?')
    .run('z'.repeat(5 * 1024 * 1024), bigTask.id)
  db.createStartingWorkerDispatch({
    creator: {
      kind: 'session',
      orcaSessionId: testOrcaSessionId('22222222-2222-4222-8222-222222222222')
    },
    maxDepth: 10,
    taskId: bigTask.id,
    startOptions: { agent: 'codex' }
  })

  const subscribeMethod = ORCHESTRATION_WORKER_DOCK_METHODS.find(
    (method) => method.name === 'orchestration.workerDockSubscribe'
  )
  expect(subscribeMethod).toBeDefined()
  if (!subscribeMethod || subscribeMethod.name !== 'orchestration.workerDockSubscribe') {
    return
  }

  const registry = new RuntimeSubscriptionRegistry()
  const activityUnsubscribes: ReturnType<typeof vi.fn>[] = []
  const runtime = {
    getOrchestrationDb: () => db,
    getAgentStatusRows: () => [],
    subscribeAgentStatusRowChanges: () => {
      const unsub = vi.fn()
      activityUnsubscribes.push(unsub)
      return unsub
    },
    registerSubscriptionCleanup: registry.register.bind(registry),
    registerOwnedSubscriptionCleanup: registry.registerOwned.bind(registry),
    cleanupSubscription: registry.cleanup.bind(registry),
    releaseSubscriptionByRequest: registry.releaseByRequest.bind(registry)
  }

  // Open a real sibling dock stream on the same connection.
  const siblingAbort = new AbortController()
  const siblingFrames: unknown[] = []
  const siblingPromise = subscribeMethod.handler(
    { party: siblingParty, includeRows: true },
    // oxlint-disable-next-line typescript/consistent-type-assertions -- SAFETY: workerDockSubscribe uses only runtime, signal, connectionId, requestId.
    {
      runtime,
      connectionId: 'conn-dock',
      requestId: 'req-dock-sibling',
      signal: siblingAbort.signal
    } as unknown as RpcContext,
    (frame) => siblingFrames.push(frame)
  )
  expect(siblingFrames).toHaveLength(1)

  // Open the oversized dock stream through the real limitRuntimeRpcReplySize + releaseEndedReplyStream path.
  const oversizeAbort = new AbortController()
  const oversizeReplies: RpcResponse[] = []
  const boundedReply = limitRuntimeRpcReplySize(
    'req-dock-oversize',
    (raw) => oversizeReplies.push(JSON.parse(raw)),
    (id, code, message) => ({
      id,
      ok: false,
      error: { code, message },
      _meta: { runtimeId: 'rt-1' }
    })
  )
  const cleanupSpy = vi.spyOn(registry, 'cleanupAndWait')

  await subscribeMethod.handler(
    { party, includeRows: true },
    // oxlint-disable-next-line typescript/consistent-type-assertions -- SAFETY: workerDockSubscribe uses only runtime, signal, connectionId, requestId.
    {
      runtime,
      connectionId: 'conn-dock',
      requestId: 'req-dock-oversize',
      signal: oversizeAbort.signal
    } as unknown as RpcContext,
    (frame) => {
      const response: RpcResponse = {
        id: 'req-dock-oversize',
        ok: true,
        streaming: true,
        result: frame,
        _meta: { runtimeId: 'rt-1' }
      }
      const whole = boundedReply(JSON.stringify(response))
      const ended =
        typeof frame === 'object' && frame !== null && 'type' in frame && frame.type === 'end'
      releaseEndedReplyStream(null, whole, response, ended, () => oversizeAbort.abort())
    }
  )

  // Must emit exactly the single oversize error (no trailing end frame), dispose the dock listener,
  // and leave zero registry entry.
  expect(oversizeReplies).toHaveLength(1)
  expect(oversizeReplies[0]).toMatchObject({
    ok: false,
    error: { code: RUNTIME_RPC_REPLY_TOO_LARGE_CODE }
  })
  expect(cleanupSpy).toHaveBeenCalledTimes(1)
  // Oversize stream's activity subscription (if attached) must be torn down while sibling stays active.
  for (const unsub of activityUnsubscribes.slice(1)) {
    expect(unsub).toHaveBeenCalledTimes(1)
  }
  cleanupSpy.mockClear()
  registry.releaseByRequest('conn-dock', 'req-dock-oversize')
  expect(cleanupSpy).not.toHaveBeenCalled()

  // Sibling dock stream stays alive until explicitly aborted.
  const beforeSiblingEnd = siblingFrames.length
  siblingAbort.abort()
  await siblingPromise
  expect(siblingFrames.slice(beforeSiblingEnd)).toEqual([{ type: 'end' }])
})
