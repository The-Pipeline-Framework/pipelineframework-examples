module org.pipelineframework.examples.agentproof
app "OpenAPI Capability Proof" via local on compute

bind AgentState = java org.pipelineframework.examples.agentproof.domain.AgentState
bind ApplicationResult = java org.pipelineframework.examples.agentproof.domain.ApplicationResult
bind LookupArguments = java org.pipelineframework.examples.agentproof.domain.LookupArguments
bind LookupResult = java org.pipelineframework.examples.agentproof.domain.LookupResult
bind RecordArguments = java org.pipelineframework.examples.agentproof.domain.RecordArguments
bind RecordResult = java org.pipelineframework.examples.agentproof.domain.RecordResult
bind RecordCommandIdGenerator = java org.pipelineframework.examples.agentproof.RecordCommandIdGenerator

connector model = proof.llm@1 (model = "deterministic-openapi-proof")

connector vendor-http = http.client@1 (
  connection = "evidence-api",
  maxRequestBytes = 65536,
  maxResponseBytes = 65536,
  requestTimeout = 5s
)

use block org.pipelineframework.examples.callable/callable-loop-proof
  bind decision.model to model
  bind proof.read to vendor-http
  bind proof.write to vendor-http (
    id = RecordCommandIdGenerator,
    duplicates = return_recorded,
    policy = (minimumMachineConfirmation = PROVIDER_ACKNOWLEDGED)
  )

pipeline of LookupResult: openapi-lookup
  query LookupArguments using vendor-http.evidence.lookup@1 (
    capture = [subject]
  ) as "Execute imported evidence lookup" terminal

pipeline of RecordResult: openapi-record
  command RecordArguments using vendor-http.evidence.record@1 (
    id = RecordCommandIdGenerator,
    duplicates = return_recorded,
    policy = (minimumMachineConfirmation = PROVIDER_ACKNOWLEDGED)
  ) as "Execute imported evidence command" terminal

pipeline of ApplicationResult: main
  pipeline AgentState using callable-loop-proof as "Call imported OpenAPI capabilities" terminal
