module com.example.polyglot.streaming
app "InvoiceStreamingProof" via local on compute

wrap CurrencyCode = string (allowedValues = ["USD", "EUR"])

record InvoiceLineItem
  sku: string
  qty: int32
  unitPrice: decimal

record InvoiceBatch
  batchSeq: int64
  batchId: uuid
  submittedAt: timestamp
  currency: CurrencyCode
  expedited: bool
  note?: string?
  mode: string
  items: list<InvoiceLineItem>

record ValidatedBatch
  batchSeq: int64
  currency: CurrencyCode
  expedited: bool
  items: list<InvoiceLineItem>

record PricedLine
  batchSeq: int64
  sku: string
  lineTotal: decimal

record SettlementSummary
  batchSeq: int64
  lineCount: int32
  grandTotal: decimal

pipeline of SettlementSummary: main
  validate InvoiceBatch as "Validate Invoice"
  split ValidatedBatch as "Split Line Items"
  aggregate PricedLine* as "Aggregate Settlement"
