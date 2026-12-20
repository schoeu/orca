import type { AgentSessionOptionCatalog } from '../catalog-providers/agent-session-option-catalog-types'
import {
  independentAgentModelCatalog,
  usesInstalledAgentModelCatalog
} from '../model-catalog/agent-model-catalog-ownership'
import type { StructuredAgentSessionOptionState } from '../structured-agent-session-options'
import { cloneStructuredAgentSessionOptionRecord } from './structured-agent-session-option-state'

export function staleAwayStructuredAgentSessionOptionState(
  current: StructuredAgentSessionOptionState
): StructuredAgentSessionOptionState {
  return {
    ...current,
    record: cloneStructuredAgentSessionOptionRecord(current.record),
    reportedPermissionMode: undefined,
    reportedEffort: undefined,
    fallbackModel: undefined,
    sessionNeverStarted: undefined,
    catalogNamesConfiguredModel: undefined,
    ...(current.acceptedInputSources
      ? { acceptedInputSources: {}, acceptedInputsStale: true as const }
      : {})
  }
}

export function pausedStructuredAgentSessionOptionState(
  current: StructuredAgentSessionOptionState,
  optionCatalog: AgentSessionOptionCatalog | null,
  coherentCatalog: boolean
): StructuredAgentSessionOptionState {
  const needsCatalogRefresh = usesInstalledAgentModelCatalog(current.record.agent, coherentCatalog)
  return {
    ...staleAwayStructuredAgentSessionOptionState(current),
    ...(optionCatalog
      ? {
          catalog: optionCatalog,
          catalogSource: 'seed' as const,
          verifiedModelIds: undefined
        }
      : {}),
    ...(needsCatalogRefresh ? { catalogRefreshPending: true as const } : {})
  }
}

/** Reconciles pause/resume catalog-barrier state when a read context attaches. */
export function reconcilePauseResumeAttach(
  current: StructuredAgentSessionOptionState,
  args: {
    paused?: boolean
    optionCatalog: AgentSessionOptionCatalog | null
    coherentCatalog: boolean
  },
  awaitingResumeCatalog: boolean
): {
  optionState: StructuredAgentSessionOptionState
  awaitingResumeCatalog: boolean
  pendingRefresh?: true
} {
  if (args.paused) {
    return {
      optionState: pausedStructuredAgentSessionOptionState(
        current,
        args.optionCatalog,
        args.coherentCatalog
      ),
      awaitingResumeCatalog: independentAgentModelCatalog(current.record.agent),
      pendingRefresh: true
    }
  }
  if (!awaitingResumeCatalog) {
    return { optionState: current, awaitingResumeCatalog: false }
  }
  return {
    optionState: resumeCatalogBarrierOptionState(current, args.optionCatalog, args.coherentCatalog),
    awaitingResumeCatalog: true
  }
}

/** Keeps prior options/catalog across same-owner resets while clearing transient reports. */
export function resetOwnerStructuredAgentSessionOptionState(
  current: StructuredAgentSessionOptionState,
  sameOwner: boolean,
  seed: () => StructuredAgentSessionOptionState
): StructuredAgentSessionOptionState {
  const kept =
    sameOwner &&
    (current.optionsAnswerPresent ||
      (current.catalogSource !== 'seed' && current.catalogSource !== null))
      ? {
          ...current,
          record: cloneStructuredAgentSessionOptionRecord(current.record),
          reportedPermissionMode: undefined,
          reportedEffort: undefined,
          fallbackModel: undefined,
          sessionNeverStarted: undefined
        }
      : seed()
  return sameOwner ? { ...kept, permissionMode: current.permissionMode } : kept
}

/** Keeps the catalog write barrier engaged after an options answer when this resume round still
 *  awaits a settled independent catalog (or when options explicitly reported unknown models). */
export function applyResumeCatalogBarrierAfterOptions(
  appliedState: StructuredAgentSessionOptionState,
  args: {
    pendingRefresh: boolean
    awaitingResumeCatalog: boolean
    coherentCatalog: boolean
    modelsKnown?: boolean
  }
): { optionState: StructuredAgentSessionOptionState; awaitingResumeCatalog: boolean } {
  const awaitingResumeCatalog =
    args.awaitingResumeCatalog || (args.pendingRefresh && args.modelsKnown === false)
  const needsCatalogBarrier =
    (awaitingResumeCatalog &&
      usesInstalledAgentModelCatalog(appliedState.record.agent, args.coherentCatalog)) ||
    (args.pendingRefresh && args.modelsKnown === false)
  const optionState =
    needsCatalogBarrier && !appliedState.catalogRefreshPending
      ? { ...appliedState, catalogRefreshPending: true as const }
      : appliedState
  return { optionState, awaitingResumeCatalog }
}

/** Engages the catalog write barrier if a resumed member enters independent-catalog mode
 *  before a settled catalog for the current resume round has landed. */
export function resumeCatalogBarrierOptionState(
  current: StructuredAgentSessionOptionState,
  optionCatalog: AgentSessionOptionCatalog | null,
  coherentCatalog: boolean
): StructuredAgentSessionOptionState {
  if (!usesInstalledAgentModelCatalog(current.record.agent, coherentCatalog)) {
    return current
  }
  if (
    current.catalogRefreshPending === true &&
    current.verifiedModelIds === undefined &&
    (!optionCatalog || current.catalogSource === 'seed')
  ) {
    return current
  }
  return {
    ...current,
    ...(optionCatalog
      ? {
          catalog: optionCatalog,
          catalogSource: 'seed' as const,
          verifiedModelIds: undefined
        }
      : { verifiedModelIds: undefined }),
    catalogRefreshPending: true as const
  }
}
