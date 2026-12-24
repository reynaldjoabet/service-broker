package domain

/**
  * Why a request is refused. `code` is the error code of the OSB specification where it defines
  * one, and our own otherwise.
  */
enum BrokerError(val code: String, val description: String) derives CanEqual {

  case NotFound                 extends BrokerError("NotFound", "Resource not found")
  case Gone                     extends BrokerError("Gone", "Resource has already been deleted")
  case Conflict(detail: String) extends BrokerError("Conflict", detail)

  case ConcurrencyConflict
      extends BrokerError(
        "ConcurrencyError",
        "Another operation is in progress for this resource"
      )

  case AsyncRequired
      extends BrokerError(
        "AsyncRequired",
        "This service plan requires client support for asynchronous service operations"
      )

  case ServiceIdMismatch
      extends BrokerError(
        "Conflict",
        "The supplied service_id does not match the service_id of the existing resource"
      )

  case PlanIdMismatch
      extends BrokerError(
        "Conflict",
        "The supplied plan_id does not match the plan_id of the existing resource"
      )

  case PlanChangeNotSupported
      extends BrokerError(
        "PlanChangeNotSupported",
        "The requested plan cannot be updated from the current plan"
      )

  case MaintenanceInfoConflict
      extends BrokerError(
        "MaintenanceInfoConflict",
        "The maintenance_info.version of the request does not match the catalog"
      )

  case UnknownService
      extends BrokerError("Conflict", "The requested service_id is not in the catalog")

  case UnknownPlan extends BrokerError("Conflict", "The requested plan_id is not in the catalog")

  case Validation(detail: String) extends BrokerError("BadRequest", detail)

}
