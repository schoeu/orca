import type { PairedRuntimeConnection } from '../../../../shared/remote-runtime/pairing/paired-runtime-connection'
import { pairedRuntimeConnectionIdentity } from '../../../../shared/remote-runtime/pairing/paired-runtime-connection'

export type RuntimeEnvironmentCapabilityVerdict = 'capable' | 'absent'

export type RuntimeEnvironmentCapabilityEvidence = {
  environmentId: string
  pairingKey: string
  epoch: number
  sequence: number
}

export type RuntimeEnvironmentCapabilityOutcome =
  | {
      kind: 'supported'
      evidence: RuntimeEnvironmentCapabilityEvidence
      runtimeId: string
      sharedControlStreams?: boolean
      streamsEpoch?: number
    }
  | { kind: 'unsupported'; evidence: RuntimeEnvironmentCapabilityEvidence; runtimeId: string }
  | { kind: 'stale_incarnation' }

type AcceptedEvidence = {
  evidence: RuntimeEnvironmentCapabilityEvidence
  verdict: RuntimeEnvironmentCapabilityVerdict
  runtimeId: string
  sharedControlStreams: boolean
  streamsEpoch: number
}

type EvidenceState = {
  epoch: number
  nextSequence: number
  streamsEpoch: number
  accepted: AcceptedEvidence | null
}

const evidenceByEnvironment = new Map<string, EvidenceState>()

export function resetRuntimeEnvironmentCapabilityEvidence(): void {
  evidenceByEnvironment.clear()
}

export function clearRuntimeEnvironmentCapabilityEvidence(environmentId: string): void {
  evidenceByEnvironment.delete(environmentId)
}

function stateFor(environmentId: string): EvidenceState {
  let state = evidenceByEnvironment.get(environmentId)
  if (!state) {
    state = { epoch: 0, nextSequence: 0, streamsEpoch: 0, accepted: null }
    evidenceByEnvironment.set(environmentId, state)
  }
  return state
}

export function captureRuntimeEnvironmentCapabilityEvidence(
  environmentId: string,
  connection: PairedRuntimeConnection
): RuntimeEnvironmentCapabilityEvidence {
  const state = stateFor(environmentId)
  return {
    environmentId,
    pairingKey: runtimeEnvironmentConnectionPairingKey(connection),
    epoch: state.epoch,
    sequence: ++state.nextSequence
  }
}

export function advanceRuntimeEnvironmentCapabilityIncarnation(environmentId: string): void {
  const state = stateFor(environmentId)
  state.epoch += 1
  state.accepted = null
}

/** A shared-control disconnect ends proof that the peer still supports multiplexed transcript streams
 *  until the reconnected socket's status check verifies it again. */
export function invalidateRuntimeEnvironmentSharedControlStreams(environmentId: string): void {
  const state = evidenceByEnvironment.get(environmentId)
  if (!state?.accepted?.sharedControlStreams) {
    return
  }
  state.streamsEpoch += 1
  state.accepted = {
    ...state.accepted,
    sharedControlStreams: false,
    streamsEpoch: state.streamsEpoch
  }
}

export function getRuntimeEnvironmentCapabilityIncarnation(environmentId: string): number {
  return stateFor(environmentId).epoch
}

export function applyRuntimeEnvironmentCapabilityVerdict(args: {
  evidence: RuntimeEnvironmentCapabilityEvidence
  verdict: RuntimeEnvironmentCapabilityVerdict
  runtimeId: string
  sharedControlStreams?: boolean
}): boolean {
  const state = stateFor(args.evidence.environmentId)
  if (
    args.evidence.epoch !== state.epoch ||
    (state.accepted !== null && args.evidence.sequence <= state.accepted.evidence.sequence)
  ) {
    return false
  }
  state.accepted = {
    evidence: args.evidence,
    verdict: args.verdict,
    runtimeId: args.runtimeId,
    sharedControlStreams: args.verdict === 'capable' && args.sharedControlStreams === true,
    streamsEpoch: state.streamsEpoch
  }
  return true
}

export function runtimeEnvironmentCapabilityOutcome(
  evidence: RuntimeEnvironmentCapabilityEvidence,
  verdict: RuntimeEnvironmentCapabilityVerdict,
  runtimeId: string,
  sharedControlStreams = false,
  streamsEpoch?: number
): RuntimeEnvironmentCapabilityOutcome {
  return verdict === 'capable'
    ? {
        kind: 'supported',
        evidence,
        runtimeId,
        ...(sharedControlStreams ? { sharedControlStreams: true, streamsEpoch } : {})
      }
    : {
        kind: 'unsupported',
        evidence,
        runtimeId
      }
}

export function getAcceptedRuntimeEnvironmentCapabilityOutcome(
  environmentId: string,
  connection: PairedRuntimeConnection,
  runtimeId: string | null
): RuntimeEnvironmentCapabilityOutcome | null {
  const accepted = stateFor(environmentId).accepted
  if (
    !accepted ||
    accepted.evidence.pairingKey !== runtimeEnvironmentConnectionPairingKey(connection) ||
    (runtimeId !== null && accepted.runtimeId !== runtimeId)
  ) {
    return null
  }
  return runtimeEnvironmentCapabilityOutcome(
    accepted.evidence,
    accepted.verdict,
    accepted.runtimeId,
    accepted.sharedControlStreams,
    accepted.streamsEpoch
  )
}

export function isRuntimeEnvironmentCapabilityOutcomeCurrent(
  outcome: RuntimeEnvironmentCapabilityOutcome
): boolean {
  if (outcome.kind === 'stale_incarnation') {
    return false
  }
  const state = stateFor(outcome.evidence.environmentId)
  if (outcome.evidence.epoch !== state.epoch) {
    return false
  }
  const accepted = state.accepted
  if (
    outcome.kind === 'supported' &&
    outcome.sharedControlStreams === true &&
    accepted &&
    (!accepted.sharedControlStreams || outcome.streamsEpoch !== state.streamsEpoch)
  ) {
    return false
  }
  if (!accepted || accepted.evidence.sequence <= outcome.evidence.sequence) {
    return true
  }
  return (
    ((outcome.kind === 'supported' &&
      accepted.verdict === 'capable' &&
      (outcome.sharedControlStreams !== true || accepted.sharedControlStreams === true)) ||
      (outcome.kind === 'unsupported' && accepted.verdict === 'absent')) &&
    accepted.runtimeId === outcome.runtimeId
  )
}

export function isRuntimeEnvironmentCapabilityPaused(environmentId: string): boolean {
  return stateFor(environmentId).accepted?.verdict === 'absent'
}

export function runtimeEnvironmentConnectionPairingKey(
  connection: PairedRuntimeConnection
): string {
  return [
    connection.endpoint,
    pairedRuntimeConnectionIdentity(connection),
    connection.hostPublicKeyB64
  ].join('\0')
}
