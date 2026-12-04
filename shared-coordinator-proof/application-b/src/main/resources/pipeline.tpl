module org.pipelineframework.examples.shared.parcel
app "shared-parcel" via local on compute

java org.pipelineframework.examples.shared.parcel
  bind ValidateService
  bind PrepareService
  bind LabelService
  bind FinishService

  record Request
    parcelId: string
    weight: int32

  record ValidatedRequest
    parcelId: string
    weight: int32

  record Measured
    parcelId: string
    charge: int64

  record Label
    parcelId: string
    label: string

  record Receipt
    parcelId: string
    receipt: string

pipeline of Receipt: main
  validate Request using ValidateService as "Validate"
  prepare ValidatedRequest using PrepareService as "Prepare"
  label Measured using LabelService as "Label"
  finish Label using FinishService as "Finish" terminal
