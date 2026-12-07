module com.example.polyglot.connector
app "InvoiceConnectorAwaitProof" via local on compute

connector fx-api = polyglot.connector@1 (
  connection = "polyglot-connector-host"
)

connector ledger-host = polyglot.connector@1 (
  connection              = "polyglot-connector-host",
  reconciliationSupported = true,
  receiptReferenceKind    = "ledger.entry.id"
)

record TransferOrder
  orderSeq: int64
  currency: string
  amount: decimal

record FxRequest
  orderSeq: int64
  currency: string
  amount: decimal

record FxQuote
  orderSeq: int64
  convertedAmount: decimal
  rateSource: string

record LedgerReceipt
  orderSeq: int64
  entryId: string
  postedAmount: decimal

record ApprovalDecision
  orderSeq: int64
  entryId: string
  postedAmount: decimal
  approver: string

record FinalNotice
  orderSeq: int64
  entryId: string
  settledAmount: decimal
  approver: string

pipeline of FinalNotice: main
  prepare TransferOrder as "Prepare Transfer"
  query FxRequest using fx-api.fx.quote@1 as "Lookup Fx Quote"
  command FxQuote using ledger-host.ledger.post@1 as "Post Ledger Entry"
  await LedgerReceipt as "Await Signoff"
  finalize ApprovalDecision as "Finalize Notice"
