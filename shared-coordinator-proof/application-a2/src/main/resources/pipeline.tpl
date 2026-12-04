module org.pipelineframework.examples.shared.expense
app "shared-expense" via local on compute

java org.pipelineframework.examples.shared.expense
  bind PrepareService
  bind FinishService
  bind ExpenseCompletionProjector

  record ApprovalReply
    approved: bool

  record Request
    requestId: string
    amount: int64

  record Pending
    requestId: string
    amount: int64
    revision: string

  record Approved
    requestId: string
    approved: bool

  record Receipt
    requestId: string
    outcome: string
    revision: string

pipeline of Receipt: main
  prepare Request using PrepareService as "Prepare"
    await Pending (
      timeout = 30m,
      correlation = interactionId,
      transport = interaction-api,
      completion = ApprovalReply via ExpenseCompletionProjector
    )
  finish Approved using FinishService as "Finish" terminal
