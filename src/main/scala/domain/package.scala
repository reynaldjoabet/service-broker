package domain

import io.circe.Json
import openservicebroker.model.LastOperationResource
import openservicebroker.model.Service

/**
  * `CanEqual` instances for types compared across services.
  *
  * The codegen output cannot be edited, so equality with `-language:strictEquality` has to be
  * enabled from this side via given `CanEqual` instances.
  */

given CanEqual[LastOperationResource.State, LastOperationResource.State] =
  CanEqual.derived

given CanEqual[Service.Requires, Service.Requires] = CanEqual.derived
given CanEqual[Json, Json]                         = CanEqual.derived
given CanEqual[Option[Json], Option[Json]]         = CanEqual.derived
