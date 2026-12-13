module org.pipelineframework.examples.openapiproof
app "OpenAPI Mapping Composition Proof" via local on compute

bind OpenApiMappingState = java org.pipelineframework.blocks.openapi.mapping.OpenApiMappingState
bind OpenApiRepresentationMappingProposal = java org.pipelineframework.blocks.openapi.mapping.OpenApiRepresentationMappingProposal

connector mapping-model = proof.mapping@1

use block org.pipelineframework.openapi/openapi-representation-mapper
  bind mapping.model to mapping-model

pipeline of OpenApiRepresentationMappingProposal: mapping-caller
  pipeline OpenApiMappingState using openapi-representation-mapper as "Call mapping authoring" terminal

pipeline of OpenApiRepresentationMappingProposal: main
  pipeline OpenApiMappingState using mapping-caller as "Exercise mapping caller" terminal
