import type { PairedRuntimeConnection } from '../../../../shared/remote-runtime/pairing/paired-runtime-connection'
import type { KnownRuntimeEnvironment } from '../../../../shared/remote-runtime/host-catalog/runtime-environments'
import { RemoteRuntimeClientError } from '../../../../shared/remote-runtime/remote-runtime-client-error'
import {
  getAcceptedRuntimeEnvironmentCapabilityOutcome,
  resetRuntimeEnvironmentCapabilityEvidence,
  type RuntimeEnvironmentCapabilityOutcome
} from './runtime-environment-capability-evidence'
import {
  getOwnedRuntimeEnvironmentStatusOwner,
  getRuntimeEnvironmentStatusOwner,
  resetRuntimeEnvironmentStatusOwners
} from './runtime-environment-request-connections'

export function resetSharedControlSupport(): void {
  resetRuntimeEnvironmentStatusOwners()
  resetRuntimeEnvironmentCapabilityEvidence()
}

export async function supportsSharedControl(
  userDataPath: string,
  environment: KnownRuntimeEnvironment,
  connection: PairedRuntimeConnection,
  timeoutMs: number,
  options?: { requireSharedControlStreams?: boolean }
): Promise<RuntimeEnvironmentCapabilityOutcome> {
  const existingSnapshot = getOwnedRuntimeEnvironmentStatusOwner(environment.id)?.read() ?? null
  // Multiplexed transcript streams never trust cached capability evidence when the host status owner
  // is blocked, retired, or awaiting post-reconnect verification.
  const canUseCached =
    !options?.requireSharedControlStreams ||
    (existingSnapshot !== null &&
      !existingSnapshot.retired &&
      existingSnapshot.verification === 'verified')
  const accepted = canUseCached
    ? getAcceptedRuntimeEnvironmentCapabilityOutcome(
        environment.id,
        connection,
        environment.runtimeId
      )
    : null
  if (accepted) {
    return accepted
  }
  const response = await (
    await getRuntimeEnvironmentStatusOwner(userDataPath, environment.id)
  ).refresh({
    timeoutMs
  })
  if (!response.ok) {
    throw new RemoteRuntimeClientError(response.error.code, response.error.message)
  }
  return (
    getAcceptedRuntimeEnvironmentCapabilityOutcome(
      environment.id,
      connection,
      response._meta.runtimeId
    ) ?? { kind: 'stale_incarnation' }
  )
}
