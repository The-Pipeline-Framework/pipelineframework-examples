module org.pipelineframework.restaurantapproval
app "Restaurant Approval" via rest on compute

bind ProcessValidateOrderRequestService = java org.pipelineframework.restaurantapproval.validate_order_request.service.ProcessValidateOrderRequestService
bind ProcessCreatePendingApprovalService = java org.pipelineframework.restaurantapproval.create_pending_approval.service.ProcessCreatePendingApprovalService
bind ProcessFinalizeRestaurantDecisionService = java org.pipelineframework.restaurantapproval.finalize_restaurant_decision.service.ProcessFinalizeRestaurantDecisionService

java org.pipelineframework.restaurantapproval.common.domain
  record PlaceRestaurantOrderRequest
    requestId: uuid
    customerName: string
    restaurantName: string
    items: string
    totalAmount: decimal
    currency: string

  record ValidatedRestaurantOrderRequest
    requestId: uuid
    customerName: string
    restaurantName: string
    items: string
    totalAmount: decimal
    currency: string
    validatedAt: timestamp

  record PendingRestaurantApproval
    orderId: uuid
    requestId: uuid
    customerName: string
    restaurantName: string
    items: string
    totalAmount: decimal
    currency: string
    createdAt: timestamp

  record RestaurantOrderAccepted
    orderId: uuid
    decidedAt: timestamp
    note: string

  record RestaurantOrderDeclined
    orderId: uuid
    decidedAt: timestamp
    note: string
    declineReason: string

  record TerminalOrderState
    orderId: uuid
    outcome: string
    resolvedAt: timestamp
    restaurantStatus: string
    summary: string

  union RestaurantDecision
    accepted: RestaurantOrderAccepted
    declined: RestaurantOrderDeclined

pipeline of TerminalOrderState: main
  validate PlaceRestaurantOrderRequest using ProcessValidateOrderRequestService as "Validate Order Request"
  create ValidatedRestaurantOrderRequest using ProcessCreatePendingApprovalService as "Create Pending Approval"
    await PendingRestaurantApproval (
      timeout = 30m,
      idempotency = [orderId],
      correlation = interactionId,
      transport = interaction-api
    )
  finalize RestaurantDecision using ProcessFinalizeRestaurantDecisionService as "Finalize Restaurant Decision" terminal
