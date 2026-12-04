module org.pipelineframework.examples.agentproof
app "Callable Loop Proof" via local on compute

bind AgentState = java org.pipelineframework.examples.agentproof.domain.AgentState
bind ApplicationResult = java org.pipelineframework.examples.agentproof.domain.ApplicationResult
bind RecordCommandIdGenerator = java org.pipelineframework.examples.agentproof.RecordCommandIdGenerator

connector model = proof.llm@1 (model = "deterministic-proof")
connector capabilities = proof.capabilities@1 (fixture = "offline")

use block org.pipelineframework.examples.callable/callable-loop-proof
  bind decision.model to model
  bind proof.read to capabilities
  bind proof.write to capabilities (
    id = RecordCommandIdGenerator,
    duplicates = return_recorded,
    policy = ()
  )

pipeline of ApplicationResult: main
  pipeline AgentState using callable-loop-proof as "Call callable loop proof" terminal
