module org.example
app "Owned Payload HTTP" via rest on compute

connector files = filesystem.objects@1

source receipts = object.filesystem (
  binding = files,
  location = (root = "target/owned-payload-http")
)

publish invoices = object.filesystem (
  binding = files,
  location = (root = "target/owned-payload-http")
)
