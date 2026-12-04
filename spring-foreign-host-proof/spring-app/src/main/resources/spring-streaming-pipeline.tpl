module org.pipelineframework.examples.springhost
app "SpringBillingStreamingProof" via local on compute

record BillingOrder
  orderId: string
  sequenceNumber: int64
  unitAmount: decimal
  lineCount: int32
  failFirstAttempt: bool

record OrderLine
  orderId: string
  lineNumber: int32
  sequenceNumber: int64
  lineAmount: decimal

record OrderSummary
  orderId: string
  sequenceNumber: int64
  totalLines: int32
  grandTotal: decimal

pipeline of OrderSummary: main
  validate BillingOrder as "Validate Order"
  expand BillingOrder as "Expand Lines"
  enrich OrderLine* (streaming = true) as "Enrich Lines"
  summarise OrderLine* as "Summarise Order"
