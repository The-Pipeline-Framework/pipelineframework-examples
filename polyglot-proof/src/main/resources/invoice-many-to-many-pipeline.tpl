module com.example.polyglot.duplex
app "InvoiceDuplexProof" via local on compute

record RawLine
  lineSeq: int64
  sku: string
  amount: decimal
  mode: string

record DuplexBatch
  batchSeq: int64
  lines: list<RawLine>

record ValidatedDuplexBatch
  batchSeq: int64
  lines: list<RawLine>

record PricedEntry
  batchSeq: int64
  lineSeq: int64
  sku: string
  amount: decimal
  mode: string

record EnrichedEntry
  batchSeq: int64
  lineSeq: int64
  sku: string
  settledAmount: decimal

record DuplexSettlementSummary
  batchSeq: int64
  lineCount: int32
  maxLineSeq: int64
  grandTotal: decimal

pipeline of DuplexSettlementSummary: main
  validate DuplexBatch as "Validate Batch"
  split ValidatedDuplexBatch as "Split Entries"
  enrich PricedEntry* (streaming = true) as "Enrich Stream"
  summarize EnrichedEntry* as "Summarize Ledger"
