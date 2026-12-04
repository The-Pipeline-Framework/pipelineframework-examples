module org.pipelineframework.stdio.demo
app "stdio-object-demo" via local on compute

java org.pipelineframework.stdio.demo.common.domain
  record GreetingRequests
    names: list<string>
  record NormalizedGreetings
    names: list<string>
  record GreetingResponse
    greetings: list<string>

bind GreetingRequestObjectMapper = java org.pipelineframework.stdio.demo.mapper.GreetingRequestObjectMapper
bind GreetingResponseObjectMapper = java org.pipelineframework.stdio.demo.mapper.GreetingResponseObjectMapper
bind NormalizeGreetingsService = java org.pipelineframework.stdio.demo.service.NormalizeGreetingsService
bind ComposeGreetingsService = java org.pipelineframework.stdio.demo.service.ComposeGreetingsService

source stdin-input = object.stdio (
  location = (endpoint = "stdin"),
  poll = (enabled = true, interval = 1s, batchSize = 1),
  payload = (mode = text, maxBytes = 1048576, charset = "UTF-8")
)

publish stdout-output = object.stdio (
  location = (endpoint = "stdout")
)

pipeline of GreetingResponse: main
  from stdin-input via GreetingRequestObjectMapper
  normalize GreetingRequests using NormalizeGreetingsService as "Normalize Greetings"
  compose NormalizedGreetings using ComposeGreetingsService as "Compose Greetings" terminal
  to stdout-output via GreetingResponseObjectMapper
