module com.example.tier3.ingress
app "Tier3MixedIngressFlow" via local on compute

connector risk-http = http.client@1 (
  baseUri           = "http://127.0.0.1:0/api",
  connection        = "risk-api",
  bearerTokenSecret = "risk-api-token",
  operations        = (
    "risk.assess" = (
      method        = "GET",
      path          = "/risk/{accountId}",
      queryParams   = ["orderSeq", "amount", "expedited"],
      successStatus = "200"
    )
  )
)

record PaymentOrder
  orderSeq: int64
  accountId: string
  amount: decimal
  expedited: bool

record RiskAssessment
  orderSeq: int64
  accountId: string
  amount: decimal
  expedited: bool
  riskTier: string

record ScoredPayment
  orderSeq: int64
  accountId: string
  amount: decimal
  expedited: bool
  riskTier: string
  score: int32

record ExpressSettlement
  orderSeq: int64
  accountId: string
  amount: decimal
  channel: string
  score: int32

record StandardSettlement
  orderSeq: int64
  accountId: string
  amount: decimal
  channel: string
  score: int32

union RoutedSettlement
  express: ExpressSettlement
  standard: StandardSettlement

record CheckpointDispatch
  orderSeq: int64
  accountId: string
  amount: decimal
  branch: string
  channel: string
  score: int32

pipeline of CheckpointDispatch: main
  query PaymentOrder using risk-http.risk.assess@1 as "Assess Risk"
  score RiskAssessment as "Score Payment"
  audit ScoredPayment (sideEffect = true) as "Audit Scored Payment"
  route ScoredPayment as "Route Settlement"
  prepare RoutedSettlement as "Prepare Checkpoint Dispatch"
