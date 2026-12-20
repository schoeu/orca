import type { RemoteRuntimeRequestConnection } from '../../../../shared/remote-runtime/requests/remote-runtime-request-connection'
import type { RemoteRuntimeSharedControlConnection } from '../../../../shared/remote-runtime/control/remote-runtime-shared-control-connection'
import { advanceRuntimeEnvironmentTransportGeneration } from './runtime-environment-transport-generation'

export type CachedRuntimeConnection = {
  pairingKey: string
  connection: RemoteRuntimeRequestConnection
}

export type CachedSharedControlConnection = {
  pairingKey: string
  connection: RemoteRuntimeSharedControlConnection
  answeredAt: () => number | null
}

/** Each server's cached request and shared-control sockets, keyed by its resolved id. */
export const requestConnections = new Map<string, CachedRuntimeConnection>()
export const sharedControlConnections = new Map<string, CachedSharedControlConnection>()

/** Retires an existing shared-control connection and advances transport generation only when one existed. */
export function retireCachedSharedControlConnection(
  environmentId: string,
  cached: CachedSharedControlConnection | undefined
): void {
  if (!cached) {
    return
  }
  advanceRuntimeEnvironmentTransportGeneration(environmentId)
  cached.connection.close()
}
