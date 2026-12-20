import { waitForPromiseWithSignal } from '../../../../shared/concurrency/abort-signal-reason'
import {
  type KnownRuntimeEnvironment,
  getPreferredPairedRuntimeConnection
} from '../../../../shared/remote-runtime/host-catalog/runtime-environments'
import { recordRuntimeEnvironmentUsage } from '../../../../shared/remote-runtime/host-store/runtime-environment-usage-record'
import type { PairedRuntimeConnection } from '../../../../shared/remote-runtime/pairing/paired-runtime-connection'
import { ELECTRON_REMOTE_RUNTIME_CLIENT_CAPABILITIES } from '../../../../shared/remote-runtime/protocol/electron-remote-runtime-client-capabilities'
import { RemoteRuntimeClientError } from '../../../../shared/remote-runtime/remote-runtime-client-error'
import { RECOVERABLE_CODES } from '../../../../shared/remote-runtime/remote-runtime-client-error-classification'
import type { RemoteRuntimeTransportSubscription } from '../../../../shared/remote-runtime/requests/remote-runtime-subscription-contract'
import { subscribeRemoteRuntimeTransport } from '../../../../shared/remote-runtime/requests/remote-runtime-subscription-transport'
import type { RuntimeRpcResponse } from '../../../../shared/remote-runtime/rpc/runtime-rpc-envelope'
import {
  getRuntimeEnvironmentCapabilityIncarnation,
  isRuntimeEnvironmentCapabilityOutcomeCurrent,
  type RuntimeEnvironmentCapabilityOutcome
} from '../connections/runtime-environment-capability-evidence'
import { subscribeRemoteRuntimeSharedControlRequest } from '../connections/runtime-environment-request-connections'
import { desktopRuntimeClientCapabilities } from '../connections/runtime-environment-shared-control-policy'
import { supportsSharedControl } from '../connections/runtime-environment-shared-control-support'
import { withRuntimeUnreachableHint } from './runtime-environment-unreachable-hint'

export type SupportOutcome = Exclude<
  RuntimeEnvironmentCapabilityOutcome,
  { kind: 'stale_incarnation' }
>

export type SupportRoute<TOutcome = SupportOutcome> = {
  environment: KnownRuntimeEnvironment
  connection: PairedRuntimeConnection
  outcome: TOutcome
}

type SubscriptionCallbacks = {
  onEvent: (
    payload:
      | { type: 'response'; response: RuntimeRpcResponse<unknown> }
      | { type: 'binary'; bytes: Uint8Array<ArrayBufferLike> }
      | { type: 'error'; code: string; message: string }
      | { type: 'close' }
  ) => void
  onClose: () => void
}

const SHARED_CONTROL_STREAM_METHODS = new Set([
  'agentSession.subscribe',
  'orchestration.workerDockSubscribe'
])

const SUPPORT_ROUTED_SUBSCRIPTIONS = new Set([
  'runtime.clientEvents.subscribe',
  'session.tabs.subscribe',
  'session.tabs.subscribeAll',
  'accounts.subscribe',
  'accounts.antigravityLoginSubscribe',
  'notifications.subscribe',
  'files.watch',
  'orchestration.workerApprovalsSubscribe',
  // Every remote chat and group member opens these on switch; share the control socket on hosts
  // advertising safe stream cancellation rather than dialing a new handshake per pane.
  ...SHARED_CONTROL_STREAM_METHODS
])

function isTransientSubscriptionSupportError(error: unknown): boolean {
  if (!error || typeof error !== 'object' || !('code' in error)) {
    return false
  }
  return typeof error.code === 'string' && RECOVERABLE_CODES.has(error.code)
}

export function shouldRouteSubscriptionBySupport(method: string): boolean {
  return SUPPORT_ROUTED_SUBSCRIPTIONS.has(method)
}

export async function subscribeSupportRoutedRuntimeEnvironment(args: {
  userDataPath: string
  environment: KnownRuntimeEnvironment
  method: string
  params: unknown
  timeoutMs: number
  callbacks: SubscriptionCallbacks
  isCurrent: () => boolean
  signal?: AbortSignal
  /** Not the user's: neither the stream nor its cleanup is use, and it stamps no "last used". */
  background?: boolean
}): Promise<RemoteRuntimeTransportSubscription> {
  const isSharedControlStream = SHARED_CONTROL_STREAM_METHODS.has(args.method)
  // A background stream is never use, so it is never "last used" either.
  let markedUsed = args.background === true
  let supportOutcome: SupportOutcome | null = null
  const callbacks = subscriptionCallbacks(args, () => {
    if (
      markedUsed ||
      !args.isCurrent() ||
      (supportOutcome && !isRuntimeEnvironmentCapabilityOutcomeCurrent(supportOutcome))
    ) {
      return false
    }
    markedUsed = true
    return true
  })
  const routed = await routeRuntimeEnvironmentSubscriptionBySupport({
    userDataPath: args.userDataPath,
    environment: args.environment,
    timeoutMs: args.timeoutMs,
    isCurrent: args.isCurrent,
    signal: args.signal,
    allowTransientFallback: isSharedControlStream,
    requireSharedControlStreams: isSharedControlStream,
    supported: (route) => {
      supportOutcome = route.outcome
      const streamOptions =
        args.background || isSharedControlStream
          ? {
              ...(args.background ? { idlePassive: true as const } : {}),
              ...(isSharedControlStream
                ? {
                    beforeSend: () => {
                      if (
                        !args.isCurrent() ||
                        !isRuntimeEnvironmentCapabilityOutcomeCurrent(route.outcome)
                      ) {
                        throw new RemoteRuntimeClientError(
                          'runtime_unavailable',
                          'Remote runtime connection changed before subscription could start.'
                        )
                      }
                    }
                  }
                : {})
            }
          : undefined
      return subscribeRemoteRuntimeSharedControlRequest(
        args.environment.id,
        route.connection,
        args.method,
        args.params,
        args.timeoutMs,
        callbacks,
        args.signal,
        streamOptions
      )
    },
    unsupported: (route) => {
      supportOutcome = route.outcome
      return subscribeRemoteRuntimeTransport(
        route.connection,
        args.method,
        args.params,
        args.timeoutMs,
        callbacks,
        {
          clientCapabilities: isSharedControlStream
            ? desktopRuntimeClientCapabilities(route.environment.id)
            : ELECTRON_REMOTE_RUNTIME_CLIENT_CAPABILITIES,
          signal: args.signal,
          ...(args.background ? { idlePassive: true } : {})
        }
      )
    }
  })
  return routed.subscription
}

export async function routeRuntimeEnvironmentSubscriptionBySupport<TSubscription>(args: {
  userDataPath: string
  environment: KnownRuntimeEnvironment
  timeoutMs: number
  isCurrent: () => boolean
  signal?: AbortSignal
  allowTransientFallback?: boolean
  requireSharedControlStreams?: boolean
  supported: (route: SupportRoute) => Promise<TSubscription>
  unsupported: (route: SupportRoute<SupportOutcome | null>) => Promise<TSubscription>
}): Promise<{ subscription: TSubscription; outcome: SupportOutcome | null }> {
  const connection = getPreferredPairedRuntimeConnection(args.environment)
  const startIncarnation = args.allowTransientFallback
    ? getRuntimeEnvironmentCapabilityIncarnation(args.environment.id)
    : null
  const outcome = await waitForPromiseWithSignal(
    supportsSharedControl(
      args.userDataPath,
      args.environment,
      connection,
      args.timeoutMs,
      args.requireSharedControlStreams ? { requireSharedControlStreams: true } : undefined
    ),
    args.signal
  ).catch((error: unknown) => {
    // Only newly multiplexed streams fall back on explicitly whitelisted transient probe errors.
    // Auth refusals, pairing changes, sleep, protocol mismatches, and caller aborts always throw.
    if (
      args.allowTransientFallback &&
      !args.signal?.aborted &&
      isTransientSubscriptionSupportError(error)
    ) {
      return null
    }
    throw error
  })
  if (
    !args.isCurrent() ||
    (outcome === null &&
      startIncarnation !== null &&
      getRuntimeEnvironmentCapabilityIncarnation(args.environment.id) !== startIncarnation) ||
    (outcome !== null &&
      (outcome.kind === 'stale_incarnation' ||
        !isRuntimeEnvironmentCapabilityOutcomeCurrent(outcome)))
  ) {
    throw new Error('Runtime environment pairing changed; refresh and try again')
  }
  const useSharedControl =
    outcome?.kind === 'supported' &&
    (!args.requireSharedControlStreams || outcome.sharedControlStreams === true)
  const subscription = await (useSharedControl
    ? args.supported({ environment: args.environment, connection, outcome })
    : args.unsupported({ environment: args.environment, connection, outcome }))
  return { subscription, outcome }
}

function subscriptionCallbacks(
  args: Pick<
    Parameters<typeof subscribeSupportRoutedRuntimeEnvironment>[0],
    'userDataPath' | 'environment' | 'callbacks'
  >,
  shouldMarkUsed: () => boolean
) {
  const connection = getPreferredPairedRuntimeConnection(args.environment)
  return {
    onResponse: (response: RuntimeRpcResponse<unknown>) => {
      if (response.ok && shouldMarkUsed()) {
        recordRuntimeEnvironmentUsage(args.userDataPath, args.environment.id, {
          runtimeId: response._meta.runtimeId
        })
      }
      args.callbacks.onEvent({ type: 'response' as const, response })
    },
    onBinary: (bytes: Uint8Array<ArrayBufferLike>) =>
      args.callbacks.onEvent({ type: 'binary' as const, bytes }),
    onError: (error: { code: string; message: string }) =>
      args.callbacks.onEvent({
        type: 'error' as const,
        code: error.code,
        message: withRuntimeUnreachableHint(args.environment, error.message, connection.endpoint)
      }),
    onClose: () => {
      args.callbacks.onEvent({ type: 'close' as const })
      args.callbacks.onClose()
    }
  }
}
