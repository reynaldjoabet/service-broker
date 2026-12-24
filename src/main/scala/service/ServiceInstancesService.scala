package service

import java.time.Instant

import cats.effect.IO
import cats.syntax.all.*

import domain.given
import domain.BrokerError
import io.circe.Json
import openservicebroker.model.*
import service.Operation.{changeOneRow, needsAsync}
import skunk.*
import skunk.circe.codec.all.jsonb
import skunk.codec.all.*
import skunk.implicits.*

object ServiceInstancesService {

  enum OperationKind(val value: String) derives CanEqual {

    case Provision   extends OperationKind("provision")
    case Update      extends OperationKind("update")
    case Deprovision extends OperationKind("deprovision")

  }

  final case class InstanceState(
      serviceId: String,
      planId: String,
      parameters: Option[Json],
      context: Option[Json],
      maintenanceInfo: Option[MaintenanceInfo],
      dashboardUrl: Option[String],
      operation: Option[Operation[OperationKind]],
      deleted: Boolean
  ) derives CanEqual {

    def running: Option[Operation[OperationKind]] = operation.filter(_.isRunning)

    /**
      * The state after an operation whose time is over.
      */
    def settle(now: Instant): InstanceState = operation.filter(_.isDue(now)) match {
      case Some(op) =>
        copy(operation = Some(op.succeeded), deleted = op.kind == OperationKind.Deprovision)
      case None => this
    }

    def isSameRequest(other: InstanceState): Boolean =
      serviceId == other.serviceId && planId == other.planId &&
        parameters == other.parameters && context == other.context

  }

  enum ProvisionResult {

    case AlreadyExists(response: ServiceInstanceProvisionResponse)
    case Created(response: ServiceInstanceProvisionResponse)
    case Accepted(op: ServiceInstanceAsyncOperation)

  }

  enum UpdateResult {

    case Updated
    case Accepted(operation: Option[String])

  }

  enum DeprovisionResult {

    case Deleted
    case Accepted(operation: Option[String])

  }

  def postgres(catalog: CatalogService, pool: SessionPool): ServiceInstancesService =
    new ServiceInstancesServiceLive(catalog, pool)

  // ---------- Queries / Commands ----------

  private val maintenanceInfo: Codec[MaintenanceInfo] = jsonb.eimap { json =>
    val cursor = json.hcursor
    (cursor.get[String]("version"), cursor.get[Option[String]]("description"))
      .mapN(MaintenanceInfo(_, _))
      .leftMap(_.getMessage)
  } { info =>
    Json.obj(
      "version"     -> Json.fromString(info.version),
      "description" -> info.description.fold(Json.Null)(Json.fromString)
    )
  }

  private val operation: Codec[Option[Operation[OperationKind]]] =
    Operation.codec(Operation.named(OperationKind.values)(_.value))

  // In the order of `Columns`.
  private val state: Codec[InstanceState] =
    (text *: text *: jsonb.opt *: jsonb.opt *: maintenanceInfo.opt *: text.opt *: operation *: bool)
      .to[InstanceState]

  private val Columns =
    """service_id, plan_id, parameters, context, maintenance_info, dashboard_url,
       operation_id, operation_kind, operation_state, operation_complete_at, deleted"""

  private val selectInstance: Query[String, InstanceState] =
    sql"SELECT #$Columns FROM service_instances WHERE instance_id = $text".query(state)

  /**
    * For changing the row; new bindings can still refer to it.
    */
  private val lockForUpdate: Query[String, InstanceState] =
    sql"SELECT #$Columns FROM service_instances WHERE instance_id = $text FOR NO KEY UPDATE"
      .query(state)

  /**
    * For deleting the row; new bindings wait, and then find that it is gone.
    */
  private val lockForDelete: Query[String, InstanceState] =
    sql"SELECT #$Columns FROM service_instances WHERE instance_id = $text FOR UPDATE".query(state)

  /**
    * Stores a new instance, or returns and locks the one that has this id already. One statement,
    * so that of several requests at once exactly one creates it. The Boolean says whether it is
    * new.
    */
  private val insertOrLock: Query[(String, InstanceState), (InstanceState, Boolean)] =
    sql"""
      INSERT INTO service_instances (instance_id, #$Columns) VALUES ($text, $state)
      ON CONFLICT (instance_id) DO SELECT FOR UPDATE
      RETURNING #$Columns, old.instance_id IS NULL
    """.query(state *: bool)

  private val updateInstance: Command[(InstanceState, String)] =
    sql"""
      UPDATE service_instances SET (#$Columns, updated_at) = ROW ($state, now())
      WHERE instance_id = $text
    """.command

  private val deleteInstance: Command[String] =
    sql"DELETE FROM service_instances WHERE instance_id = $text".command

  // ---------- Implementation ----------

  private final class ServiceInstancesServiceLive(catalog: CatalogService, pool: SessionPool)
      extends ServiceInstancesService {

    private def inTransaction[A](body: Session[IO] => IO[A]): IO[A] =
      pool.use(session => session.transaction.surround(body(session)))

    /**
      * The instance as it is now. Reads without a lock, because platforms poll this; only the first
      * read after an operation has ended locks the row and records the result.
      */
    private def current(instanceId: String): IO[Option[InstanceState]] =
      pool.use { session =>
        (session.option(selectInstance)(instanceId), IO.realTimeInstant).flatMapN {
          case (Some(stored), now) if stored.settle(now) != stored =>
            session.transaction.surround(settleStored(session, instanceId))
          case (stored, _) => IO.pure(stored)
        }
      }

    private def settleStored(session: Session[IO], instanceId: String): IO[Option[InstanceState]] =
      (session.option(lockForDelete)(instanceId), IO.realTimeInstant).flatMapN {
        case (Some(stored), now) =>
          val settled = stored.settle(now)
          val persist =
            if (settled == stored) IO.unit
            else if (settled.deleted) session.changeOneRow(deleteInstance, instanceId)
            else session.changeOneRow(updateInstance, (settled, instanceId))
          persist.as(Some(settled))
        case (None, _) => IO.none
      }

    def provision(
        instanceId: String,
        body: ServiceInstanceProvisionRequestBody,
        acceptsIncomplete: Boolean
    ): IO[Either[BrokerError, ProvisionResult]] =
      catalog.findPlan(body.serviceId, body.planId).flatMap {
        case None                                                 => IO.pure(Left(BrokerError.UnknownPlan))
        case Some(plan) if needsAsync(plan) && !acceptsIncomplete =>
          IO.pure(Left(BrokerError.AsyncRequired))
        case Some(plan) =>
          for {
            op    <- Option.when(needsAsync(plan))(Operation.start(OperationKind.Provision)).sequence
            wanted = InstanceState(
                       serviceId = body.serviceId,
                       planId = body.planId,
                       parameters = body.parameters,
                       context = body.context,
                       maintenanceInfo = None,
                       dashboardUrl = None,
                       operation = op,
                       deleted = false
                     )
            result <- inTransaction(store(_, instanceId, wanted))
          } yield result
      }

    private def store(
        session: Session[IO],
        instanceId: String,
        wanted: InstanceState
    ): IO[Either[BrokerError, ProvisionResult]] =
      (session.unique(insertOrLock)((instanceId, wanted)), IO.realTimeInstant).flatMapN {
        case ((_, true), _) =>
          IO.pure(Right(wanted.operation match {
            case Some(op) => accepted(op)
            case None     => ProvisionResult.Created(ServiceInstanceProvisionResponse())
          }))
        case ((stored, false), now) =>
          val existing = stored.settle(now)
          // Deleting it, rather than overwriting it, also deletes the bindings it had.
          if (existing.deleted) {
            session.changeOneRow(deleteInstance, instanceId) *> store(session, instanceId, wanted)
          } else IO.pure(repeated(existing, wanted))
      }

    /**
      * The answer when the instance is there already. A request sent again while the first one runs
      * gets that operation: "The operation string MUST match that returned for the original
      * request" (OSB, Provisioning, 202).
      */
    private def repeated(
        existing: InstanceState,
        wanted: InstanceState
    ): Either[BrokerError, ProvisionResult] = existing.running match {
      case Some(op) if op.kind != OperationKind.Provision => Left(BrokerError.ConcurrencyConflict)
      case _ if !existing.isSameRequest(wanted)           =>
        Left(BrokerError.Conflict("Service instance already exists with different attributes"))
      case Some(op) => Right(accepted(op))
      case None     =>
        val response = ServiceInstanceProvisionResponse(dashboardUrl = existing.dashboardUrl)
        Right(ProvisionResult.AlreadyExists(response))
    }

    private def accepted(op: Operation[OperationKind]): ProvisionResult =
      ProvisionResult.Accepted(ServiceInstanceAsyncOperation(operation = Some(op.id)))

    def update(
        instanceId: String,
        body: ServiceInstanceUpdateRequestBody,
        acceptsIncomplete: Boolean
    ): IO[Either[BrokerError, UpdateResult]] =
      inTransaction { session =>
        (session.option(lockForUpdate)(instanceId), IO.realTimeInstant).flatMapN { (stored, now) =>
          stored.map(_.settle(now)).filterNot(_.deleted) match {
            case None                                                   => IO.pure(Left(BrokerError.NotFound))
            case Some(existing) if existing.serviceId != body.serviceId =>
              IO.pure(Left(BrokerError.ServiceIdMismatch))
            case Some(existing) =>
              val wanted = existing.copy(
                planId = body.planId.getOrElse(existing.planId),
                parameters = body.parameters.orElse(existing.parameters),
                context = body.context.orElse(existing.context)
              )
              catalog.findPlan(wanted.serviceId, wanted.planId).flatMap {
                case None                                                 => IO.pure(Left(BrokerError.UnknownPlan))
                case Some(plan) if needsAsync(plan) && !acceptsIncomplete =>
                  IO.pure(Left(BrokerError.AsyncRequired))
                case Some(plan) =>
                  existing.running match {
                    // The same request again: the running update has stored these values already.
                    case Some(op)
                        if op.kind == OperationKind.Update && existing.isSameRequest(wanted) =>
                      IO.pure(Right(UpdateResult.Accepted(Some(op.id))))
                    case Some(_) => IO.pure(Left(BrokerError.ConcurrencyConflict))
                    case None    => change(session, instanceId, wanted, needsAsync(plan))
                  }
              }
          }
        }
      }

    private def change(
        session: Session[IO],
        instanceId: String,
        wanted: InstanceState,
        async: Boolean
    ): IO[Either[BrokerError, UpdateResult]] =
      for {
        op <- Option.when(async)(Operation.start(OperationKind.Update)).sequence
        _  <- session.changeOneRow(updateInstance, (wanted.copy(operation = op), instanceId))
      } yield Right(op.fold(UpdateResult.Updated)(op => UpdateResult.Accepted(Some(op.id))))

    def deprovision(
        instanceId: String,
        serviceId: String,
        planId: String,
        acceptsIncomplete: Boolean
    ): IO[Either[BrokerError, DeprovisionResult]] =
      catalog.findPlan(serviceId, planId).map(_.exists(needsAsync)).flatMap { async =>
        if (async && !acceptsIncomplete) IO.pure(Left(BrokerError.AsyncRequired))
        else {
          inTransaction { session =>
            (session.option(lockForDelete)(instanceId), IO.realTimeInstant).flatMapN {
              (stored, now) =>
                stored.map(_.settle(now)).filterNot(_.deleted) match {
                  case None                                              => IO.pure(Left(BrokerError.Gone))
                  case Some(existing) if existing.serviceId != serviceId =>
                    IO.pure(Left(BrokerError.ServiceIdMismatch))
                  case Some(existing) if existing.planId != planId =>
                    IO.pure(Left(BrokerError.PlanIdMismatch))
                  case Some(existing) =>
                    remove(session, instanceId, existing, async).map(Right(_))
                }
            }
          }
        }
      }

    private def remove(
        session: Session[IO],
        instanceId: String,
        existing: InstanceState,
        async: Boolean
    ): IO[DeprovisionResult] =
      existing.running match {
        case Some(op) if op.kind == OperationKind.Deprovision =>
          IO.pure(DeprovisionResult.Accepted(Some(op.id)))
        // Takes the place of a provision or an update that still runs, which the spec allows.
        case _ if async =>
          for {
            op <- Operation.start(OperationKind.Deprovision)
            _  <- session.changeOneRow(
                   updateInstance,
                   (existing.copy(operation = Some(op)), instanceId)
                 )
          } yield DeprovisionResult.Accepted(Some(op.id))
        case _ => session.changeOneRow(deleteInstance, instanceId).as(DeprovisionResult.Deleted)
      }

    def fetch(
        instanceId: String,
        serviceId: Option[String],
        planId: Option[String]
    ): IO[Either[BrokerError, ServiceInstanceResource]] =
      current(instanceId).map(_.filterNot(_.deleted).toRight(BrokerError.NotFound).flatMap { s =>
        s.running.map(_.kind) match {
          case Some(OperationKind.Provision)              => Left(BrokerError.NotFound)
          case Some(_)                                    => Left(BrokerError.ConcurrencyConflict)
          case None if serviceId.exists(_ != s.serviceId) => Left(BrokerError.ServiceIdMismatch)
          case None if planId.exists(_ != s.planId)       => Left(BrokerError.PlanIdMismatch)
          case None                                       =>
            Right(
              ServiceInstanceResource(
                serviceId = Some(s.serviceId),
                planId = Some(s.planId),
                dashboardUrl = s.dashboardUrl,
                parameters = s.parameters,
                maintenanceInfo = s.maintenanceInfo
              )
            )
        }
      })

    def lastOperation(
        instanceId: String,
        serviceId: Option[String],
        planId: Option[String],
        operationId: Option[String]
    ): IO[Either[BrokerError, LastOperationResource]] =
      current(instanceId).map { instance =>
        instance
          .flatMap(_.operation)
          .filter(op => operationId.forall(_ == op.id))
          .map(op => LastOperationResource(state = op.state, description = op.description))
          .toRight(BrokerError.NotFound)
      }

  }

}

trait ServiceInstancesService {

  import ServiceInstancesService.*

  def provision(
      instanceId: String,
      body: ServiceInstanceProvisionRequestBody,
      acceptsIncomplete: Boolean
  ): IO[Either[BrokerError, ProvisionResult]]

  def update(
      instanceId: String,
      body: ServiceInstanceUpdateRequestBody,
      acceptsIncomplete: Boolean
  ): IO[Either[BrokerError, UpdateResult]]

  def deprovision(
      instanceId: String,
      serviceId: String,
      planId: String,
      acceptsIncomplete: Boolean
  ): IO[Either[BrokerError, DeprovisionResult]]

  def fetch(
      instanceId: String,
      serviceId: Option[String],
      planId: Option[String]
  ): IO[Either[BrokerError, ServiceInstanceResource]]

  def lastOperation(
      instanceId: String,
      serviceId: Option[String],
      planId: Option[String],
      operationId: Option[String]
  ): IO[Either[BrokerError, LastOperationResource]]

}
