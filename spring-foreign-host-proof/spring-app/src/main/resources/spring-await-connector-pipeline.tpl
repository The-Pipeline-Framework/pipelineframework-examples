module org.pipelineframework.examples.springhost
app "SpringAwaitProof" via local on compute

record PaymentAwaitRequest
  paymentId: string
  sequenceNumber: int64
  amount: decimal
  failFirstAttempt: bool

record PaymentSettled
  paymentId: string
  sequenceNumber: int64
  settledAmount: decimal

record AccountLookup
  accountId: string

record AccountProfile
  accountId: string
  tier: string
  region: string

record ChargeCommand
  accountId: string
  amount: decimal
  simulateAmbiguous: bool

record ChargeReceipt
  chargeId: string
  accountId: string
  chargedAmount: decimal
  idempotencyKey: string

pipeline of PaymentSettled: main
  prepare PaymentAwaitRequest as "Prepare Payment"
  await PaymentAwaitRequest as "Await Settlement"
  finalise PaymentSettled as "Finalise Payment"
