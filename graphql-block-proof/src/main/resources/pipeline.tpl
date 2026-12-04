module org.pipelineframework.examples.graphqlproof
app "GraphQL Block Proof" via local on compute

bind GraphQlAgentState = java org.pipelineframework.blocks.graphql.agent.GraphQlAgentState
bind GraphQlAgentCompletion = java org.pipelineframework.blocks.graphql.agent.GraphQlAgentCompletion
bind GraphQlEffectKeyCommandIdGenerator = java org.pipelineframework.connector.graphql.GraphQlEffectKeyCommandIdGenerator

connector decision-model = proof.graphql.llm@1 (model = "deterministic-graphql-proof")

connector primary-graphql = graphql.smallrye@1 (
  connection = "primary-graphql",
  operations = (
    "customer.lookup" = (
      kind = QUERY,
      operationName = CustomerLookup,
      resource = "graphql/customer-lookup.graphql",
      sha256 = "bce03f6448ac6810ddd31d019cc6f6ebb9644d1c556d1b67fd64328fe91bdc18"
    ),
    "customer.update" = (
      kind = MUTATION,
      operationName = CustomerUpdate,
      resource = "graphql/customer-update.graphql",
      sha256 = "d8880449c38b3c50c2102bff7a8132267d31ec249ba6e60d2d721d6c21235514"
    )
  )
)

use block org.pipelineframework.graphql/graphql-agent
  bind llm.decide to decision-model
  bind graphql.read to primary-graphql
  bind graphql.write to primary-graphql (
    id = GraphQlEffectKeyCommandIdGenerator,
    duplicates = return_recorded,
    policy = (
      requiredExecutionPosture = AUTOMATED,
      minimumMachineConfirmation = PROVIDER_ACKNOWLEDGED
    )
  )

pipeline of GraphQlAgentCompletion: main
  pipeline GraphQlAgentState using graphql-agent as "Run reusable GraphQL agent" terminal
