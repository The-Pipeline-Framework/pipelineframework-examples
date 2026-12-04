module org.pipelineframework.examples.openapiproof
app "OpenAPI Callback Proof" via local on compute

bind JobCommandIdGenerator = java org.pipelineframework.examples.openapiproof.JobCommandIdGenerator
bind JobCallbackEndpointResolver = java org.pipelineframework.examples.openapiproof.JobCallbackEndpointResolver
bind JobCallbackAuthenticator = java org.pipelineframework.examples.openapiproof.JobCallbackAuthenticator
bind JobCompletionProjector = java org.pipelineframework.examples.openapiproof.JobCompletionProjector

java org.pipelineframework.examples.agentproof.domain
  record StartJobRequest
    jobId: string
    value: string
  record JobAccepted
    jobId: string
    accepted: bool
  record JobCallback
    jobId: string
    status: string
  record JobResult
    jobId: string
    value: string
    status: string

connector jobs-http = http.client@1 (
  connection = "jobs-api",
  maxRequestBytes = 65536,
  maxResponseBytes = 65536,
  requestTimeout = 5s
)

pipeline of JobResult: main
  command StartJobRequest using jobs-http.job.start@1 (
    id = JobCommandIdGenerator,
    duplicates = return_recorded,
    policy = (minimumMachineConfirmation = PROVIDER_ACKNOWLEDGED)
  ) as "Start provider job" terminal
    await JobAccepted (
      timeout = 30s,
      correlation = signedResumeToken,
      callback = job.completed (endpoint = JobCallbackEndpointResolver, auth = JobCallbackAuthenticator),
      completion = JobCallback via JobCompletionProjector
    )
