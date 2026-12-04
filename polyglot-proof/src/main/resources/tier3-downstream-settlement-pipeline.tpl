module com.example.tier3.settlement
app "Tier3DownstreamSettlementFlow" via local on compute

connector settlement-http = http.client@1 (
  baseUri           = "http://127.0.0.1:0/api",
  connection        = "settlement-api",
  bearerTokenSecret = "settlement-api-token",
  operations        = (
    "settlement.post" = (
      method            = "POST",
      path              = "/settlements",
      idempotencyHeader = "Idempotency-Key",
      successStatus     = "201"
    )
  )
)

record CheckpointDispatch
  orderSeq: int64
  accountId: string
  amount: decimal
  branch: string
  channel: string
  score: int32

record SettlementInstruction
  orderSeq: int64
  accountId: string
  amount: decimal
  branch: string
  channel: string
  instructionRef: string

record SettlementConfirmation
  settlementId: string
  orderSeq: int64
  branch: string
  settledAmount: decimal

pipeline of SettlementConfirmation: main
  format CheckpointDispatch as "Format Settlement Instruction"
  command SettlementInstruction using settlement-http.settlement.post@1 as "Post Settlement"
