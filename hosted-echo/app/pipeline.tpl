module com.example.echo
app "hosted-echo" via local on compute

bind StableId = java com.example.echo.application.StableId
bind FixtureCallback = java com.example.echo.application.FixtureCallback
bind EchoProjector = java com.example.echo.application.EchoProjector

connector store = fixture.echo@1

java com.example.echo
  record EchoInput
    value: string
  record EchoAcknowledgement
    value: string
  record EchoCompletion
    value: string
  record EchoOutput
    value: string

pipeline of EchoOutput: main
  command EchoInput using store.echo@1 (
    id = StableId,
    duplicates = return_recorded
  ) as "Echo" terminal
    await EchoAcknowledgement (
      timeout = 10m,
      correlation = signedResumeToken,
      callback = completed (endpoint = FixtureCallback, auth = FixtureCallback),
      completion = EchoCompletion via EchoProjector
    )
