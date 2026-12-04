module com.example.polyglot.sigkill
app "SigkillEquivalenceProof" via local on compute

record PaymentInput
  paymentId: string
  sequenceNumber: int64
  amount: decimal
  failFirstAttempt: bool

record ValidatedPayment
  paymentId: string
  sequenceNumber: int64
  amount: decimal

record SettlementNotice
  paymentId: string
  sequenceNumber: int64
  settledAmount: decimal

record PaymentReceipt
  paymentId: string
  sequenceNumber: int64
  settledAmount: decimal

pipeline of PaymentReceipt: main
  validate PaymentInput as "Validate Payment"
  await ValidatedPayment as "Await Settlement"
  finalize SettlementNotice as "Finalize Receipt"
