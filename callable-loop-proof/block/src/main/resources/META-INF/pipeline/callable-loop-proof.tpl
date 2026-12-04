bind <tpf.llm.AgentCall> = java org.pipelineframework.examples.agentproof.domain.AgentCall
bind <tpf.connector.OperationObservation> = java org.pipelineframework.examples.agentproof.domain.OperationObservation
bind ObservationReducerService = java org.pipelineframework.examples.agentproof.ObservationReducerService

java org.pipelineframework.examples.agentproof.domain
  record AgentState
    effectScope: string
    nextEffectKey: string
    evidence: string
    phase: string

  record ApplicationResult
    summary: string
    turns: int32

  record LookupArguments
    subject: string
    mapping http.evidence.lookup.request (
      fields = (subject = subject),
      constants = (verbose = true, "body.key" = evidence)
    )

  record LookupResult
    evidence: string
    mapping http.evidence.lookup.response (
      fields = (evidence = "payload.value")
    )

  record RecordArguments
    action: string
    effectKey: string
    mapping http.evidence.record.request (
      fields = (action = value, effectKey = effect_key)
    )

  record RecordResult
    confirmation: string
    mapping http.evidence.record.response (
      fields = (confirmation = receipt)
    )

  union AgentDecision
    call: AgentCall
    complete: ApplicationResult

pipeline of ApplicationResult: callable-loop-proof
  query AgentState using decision.model/decide@1 (
    config = (
      instructions = "Select exactly one release-pinned alternative from the supplied AgentState.",
      modelInputExcludes = [effectScope, nextEffectKey],
      callContext = (
        state = effectScope,
        evidence = evidence,
        phase = phase,
        nextEffectKey = nextEffectKey
      )
    ),
    callables = (
      lookup = (
        using = proof.read,
        operation = evidence.lookup,
        operationVersion = 1,
        kind = query,
        input = LookupArguments
      ),
      record = (
        using = proof.write,
        operation = evidence.record,
        operationVersion = 1,
        kind = command,
        input = RecordArguments,
        trustedArguments = (effectKey = nextEffectKey)
      )
    )
  ) as "Decide"
  match AgentDecision
    call:
      dynamic AgentCall using "Decide" as "Invoke proposal"
      reduce OperationObservation using ObservationReducerService as "Reduce observation"
      pipeline AgentState using self as "Recur"
    complete: terminal
