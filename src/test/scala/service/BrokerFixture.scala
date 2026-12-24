package service

import cats.effect.IO

import io.circe.Json
import munit.CatsEffectSuite
import openservicebroker.model.*

/**
  * Both services on an empty database, with one plan that works at once and one that takes time.
  */
trait BrokerFixture { self: CatsEffectSuite =>

  protected val ServiceId = "service-1"
  protected val SyncPlan  = "plan-sync"
  protected val OtherPlan = "plan-other"
  protected val AsyncPlan = "plan-async"

  private val catalog = CatalogService.static(
    Catalog(services =
      Some(
        Seq(
          Service(
            name = "test",
            id = ServiceId,
            description = "test",
            bindable = true,
            plans = Seq(
              Plan(id = SyncPlan, name = "sync", description = "at once"),
              Plan(id = OtherPlan, name = "other", description = "at once"),
              Plan(
                id = AsyncPlan,
                name = "async",
                description = "takes time",
                maximumPollingDuration = Some(60)
              )
            )
          )
        )
      )
    )
  )

  protected final class Broker(val database: TestDatabase) {

    val instances: ServiceInstancesService =
      ServiceInstancesService.postgres(catalog, database.pool)

    val bindings: ServiceBindingsService =
      ServiceBindingsService.postgres(catalog, instances, database.pool)

  }

  override def beforeAll(): Unit = TestDatabase.start()

  protected def brokerTest(name: String)(body: Broker => IO[Unit])(using munit.Location): Unit =
    test(name)(TestDatabase.resource.use(database => body(Broker(database))))

  protected def size(n: Int): Option[Json] = Some(Json.obj("size" -> Json.fromInt(n)))

  protected def provisionBody(
      plan: String,
      parameters: Option[Json] = None
  ): ServiceInstanceProvisionRequestBody =
    ServiceInstanceProvisionRequestBody(
      serviceId = ServiceId,
      planId = plan,
      organizationGuid = "org",
      spaceGuid = "space",
      parameters = parameters
    )

  protected def updateBody(
      plan: Option[String] = None,
      parameters: Option[Json] = None
  ): ServiceInstanceUpdateRequestBody =
    ServiceInstanceUpdateRequestBody(serviceId = ServiceId, planId = plan, parameters = parameters)

  protected def bindBody(plan: String, parameters: Option[Json] = None): ServiceBindingRequest =
    ServiceBindingRequest(serviceId = ServiceId, planId = plan, parameters = parameters)

}
