module org.example
app "Payload boundaries" via rest on compute

record InvoiceInput
  payload_ref: payload_ref

record ReceiptOutput
  payload_ref: payload_ref

source receipts = object.filesystem (binding = files)
publish invoices = object.filesystem (binding = files)

payload receipt = download receipts (
  canonicalType      = ReceiptOutput,
  referenceField     = payload_ref,
  contentTypes       = ["application/pdf"],
  authorizationScope = "receipt.read"
)

payload invoice = upload invoices (
  canonicalType      = InvoiceInput,
  referenceField     = payload_ref,
  contentTypes       = ["application/pdf"],
  maxBytes           = 1024,
  authorizationScope = "invoice.write"
)
