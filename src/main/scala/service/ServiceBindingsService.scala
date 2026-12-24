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

object ServiceBindingsService {

  enum OperationKind(val value: String) derives CanEqual {

    case Bind   extends OperationKind("bind")
    case Unbind extends OperationKind("unbind")

  }

  final case class BindingKey(instanceId: String, bindingId: String)

  final case class BindingState(
      serviceId: String,
      planId: String,
      parameters: Option[Json],
      context: Option[Json],
      credentials: Option[Json],
      syslogDrainUrl: Option[String],
      routeServiceUrl: Option[String],
      operation: Option[Operation[OperationKind]],
      deleted: Boolean
  ) derives CanEqual {

    def running: Option[Operation[OperationKind]] = operation.filter(_.isRunning)

    /**
      * The state after an operation whose time is over. A bind that has ended has its credentials.
      */
    def settle(key: BindingKey, now: Instant): BindingState =
      operation.filter(_.isDue(now)) match {
        case Some(op) =>
          op.kind match {
            case OperationKind.Bind =>
              copy(operation = Some(op.succeeded), credentials = Some(fakeCredentials(key)))
            case OperationKind.Unbind => copy(operation = Some(op.succeeded), deleted = true)
          }
        case None => this
      }

    def isSameRequest(other: BindingState): Boolean =
      serviceId == other.serviceId && planId == other.planId &&
        parameters == other.parameters && context == other.context

  }

  enum BindResult {

    case AlreadyExists(response: ServiceBindingResponse)
    case Created(response: ServiceBindingResponse)
    case Accepted(operation: Option[String])

  }

  enum UnbindResult {

    case Deleted
    case Accepted(operation: Option[String])

  }

  def postgres(
      catalog: CatalogService,
      instances: ServiceInstancesService,
      pool: SessionPool
  ): ServiceBindingsService = new ServiceBindingsServiceLive(catalog, instances, pool)

  private def fakeCredentials(key: BindingKey): Json =
    Json.obj(
      "uri"      -> Json.fromString(s"postgres://user:pwd@example.com/${key.instanceId}"),
      "username" -> Json.fromString(s"user-${key.bindingId}"),
      "password" -> Json.fromString("changeme")
    )

  // ---------- Queries / Commands ----------

  private val bindingKey: Codec[BindingKey] = (text *: text).to[BindingKey]

  private val operation: Codec[Option[Operation[OperationKind]]] =
    Operation.codec(Operation.named(OperationKind.values)(_.value))

  // In the order of `Columns`.
  private val state: Codec[BindingState] =
    (text *: text *: jsonb.opt *: jsonb.opt *: jsonb.opt *: text.opt *: text.opt *: operation *:
      bool).to[BindingState]

  private val Columns =
    """service_id, plan_id, parameters, context, credentials, syslog_drain_url, route_service_url,
       operation_id, operation_kind, operation_state, operation_complete_at, deleted"""

  private val selectBinding: Query[BindingKey, BindingState] =
    sql"SELECT #$Columns FROM service_bindings WHERE (instance_id, binding_id) = ($bindingKey)"
      .query(state)

  private val lockBinding: Query[BindingKey, BindingState] =
    sql"""
      SELECT #$Columns FROM service_bindings WHERE (instance_id, binding_id) = ($bindingKey)
      FOR UPDATE
    """.query(state)

  /**
    * Stores a new binding, or returns and locks the one that has this id already. One statement, so
    * that of several requests at once exactly one creates it. The Boolean says whether it is new.
    */
  private val insertOrLock: Query[(BindingKey, BindingState), (BindingState, Boolean)] =
    sql"""
      INSERT INTO service_bindings (instance_id, binding_id, #$Columns) VALUES ($bindingKey, $state)
      ON CONFLICT (instance_id, binding_id) DO SELECT FOR UPDATE
      RETURNING #$Columns, old.instance_id IS NULL
    """.query(state *: bool)

  private val updateBinding: Command[(BindingState, BindingKey)] =
    sql"""
      UPDATE service_bindings SET (#$Columns, updated_at) = ROW ($state, now())
      WHERE (instance_id, binding_id) = ($bindingKey)
    """.command

  private val deleteBinding: Command[BindingKey] =
    sql"DELETE FROM service_bindings WHERE (instance_id, binding_id) = ($bindingKey)".command

  // ---------- Implementation ----------

  private final class ServiceBindingsServiceLive(
      catalog: CatalogService,
      instances: ServiceInstancesService,
      pool: SessionPool
  ) extends ServiceBindingsService {

    private val noInstance: BrokerError =
      BrokerError.Conflict("Service instance does not exist or is still being provisioned")

    private def inTransaction[A](body: Session[IO] => IO[A]): IO[A] =
      pool.use(session => session.transaction.surround(body(session)))

    /**
      * The binding as it is now. Reads without a lock, because platforms poll this; only the first
      * read after an operation has ended locks the row and records the result.
      */
    private def current(key: BindingKey): IO[Option[BindingState]] =
      pool.use { session =>
        (session.option(selectBinding)(key), IO.realTimeInstant).flatMapN {
          case (Some(stored), now) if stored.settle(key, now) != stored =>
            session.transaction.surround(settleStored(session, key))
          case (stored, _) => IO.pure(stored)
        }
      }

    private def settleStored(session: Session[IO], key: BindingKey): IO[Option[BindingState]] =
      (session.option(lockBinding)(key), IO.realTimeInstant).flatMapN {
        case (Some(stored), now) =>
          val settled = stored.settle(key, now)
          val persist =
            if (settled == stored) IO.unit
            else if (settled.deleted) session.changeOneRow(deleteBinding, key)
            else session.changeOneRow(updateBinding, (settled, key))
          persist.as(Some(settled))
        case (None, _) => IO.none
      }

    def bind(
        instanceId: String,
        bindingId: String,
        body: ServiceBindingRequest,
        acceptsIncomplete: Boolean
    ): IO[Either[BrokerError, BindResult]] =
      instances.fetch(instanceId, Some(body.serviceId), Some(body.planId)).flatMap {
        case Left(BrokerError.NotFound) => IO.pure(Left(noInstance))
        case Left(other)                => IO.pure(Left(other))
        case Right(_)                   =>
          catalog.findPlan(body.serviceId, body.planId).flatMap {
            case None                                                 => IO.pure(Left(BrokerError.UnknownPlan))
            case Some(plan) if needsAsync(plan) && !acceptsIncomplete =>
              IO.pure(Left(BrokerError.AsyncRequired))
            case Some(plan) =>
              create(BindingKey(instanceId, bindingId), body, needsAsync(plan))
          }
      }

    private def create(
        key: BindingKey,
        body: ServiceBindingRequest,
        async: Boolean
    ): IO[Either[BrokerError, BindResult]] =
      for {
        op    <- Option.when(async)(Operation.start(OperationKind.Bind)).sequence
        wanted = BindingState(
                   serviceId = body.serviceId,
                   planId = body.planId,
                   parameters = body.parameters,
                   context = body.context,
                   credentials = Option.unless(async)(fakeCredentials(key)),
                   syslogDrainUrl = None,
                   routeServiceUrl = None,
                   operation = op,
                   deleted = false
                 )
        result <- inTransaction(store(_, key, wanted)).recover {
                    // The instance was deleted after we looked at it.
                    case SqlState.ForeignKeyViolation(_) => Left(noInstance)
                  }
      } yield result

    private def store(
        session: Session[IO],
        key: BindingKey,
        wanted: BindingState
    ): IO[Either[BrokerError, BindResult]] =
      (session.unique(insertOrLock)((key, wanted)), IO.realTimeInstant).flatMapN {
        case ((_, true), _) =>
          IO.pure(Right(wanted.operation match {
            case Some(op) => BindResult.Accepted(Some(op.id))
            case None     => BindResult.Created(response(wanted))
          }))
        case ((stored, false), now) =>
          val existing = stored.settle(key, now)
          if (existing.deleted) {
            session.changeOneRow(deleteBinding, key) *> store(session, key, wanted)
          } else IO.pure(repeated(existing, wanted))
      }

    /**
      * The answer when the binding is there already. A request sent again while the first one runs
      * gets that operation: "The operation string MUST match that returned for the original
      * request" (OSB, Binding, 202).
      */
    private def repeated(
        existing: BindingState,
        wanted: BindingState
    ): Either[BrokerError, BindResult] = existing.running match {
      case Some(op) if op.kind != OperationKind.Bind => Left(BrokerError.ConcurrencyConflict)
      case _ if !existing.isSameRequest(wanted)      =>
        Left(BrokerError.Conflict("Service binding already exists with different attributes"))
      case Some(op) => Right(BindResult.Accepted(Some(op.id)))
      case None     => Right(BindResult.AlreadyExists(response(existing)))
    }

    private def response(binding: BindingState): ServiceBindingResponse =
      ServiceBindingResponse(credentials = binding.credentials)

    def unbind(
        instanceId: String,
        bindingId: String,
        serviceId: String,
        planId: String,
        acceptsIncomplete: Boolean
    ): IO[Either[BrokerError, UnbindResult]] = {
      val key = BindingKey(instanceId, bindingId)
      catalog.findPlan(serviceId, planId).map(_.exists(needsAsync)).flatMap { async =>
        if (async && !acceptsIncomplete) IO.pure(Left(BrokerError.AsyncRequired))
        else {
          inTransaction { session =>
            (session.option(lockBinding)(key), IO.realTimeInstant).flatMapN { (stored, now) =>
              stored.map(_.settle(key, now)).filterNot(_.deleted) match {
                case None                                              => IO.pure(Left(BrokerError.Gone))
                case Some(existing) if existing.serviceId != serviceId =>
                  IO.pure(Left(BrokerError.ServiceIdMismatch))
                case Some(existing) if existing.planId != planId =>
                  IO.pure(Left(BrokerError.PlanIdMismatch))
                case Some(existing) => remove(session, key, existing, async).map(Right(_))
              }
            }
          }
        }
      }
    }

    private def remove(
        session: Session[IO],
        key: BindingKey,
        existing: BindingState,
        async: Boolean
    ): IO[UnbindResult] =
      existing.running match {
        case Some(op) if op.kind == OperationKind.Unbind =>
          IO.pure(UnbindResult.Accepted(Some(op.id)))
        // Takes the place of a bind that still runs, which the spec allows.
        case _ if async =>
          for {
            op <- Operation.start(OperationKind.Unbind)
            _  <- session.changeOneRow(updateBinding, (existing.copy(operation = Some(op)), key))
          } yield UnbindResult.Accepted(Some(op.id))
        case _ => session.changeOneRow(deleteBinding, key).as(UnbindResult.Deleted)
      }

    def fetch(
        instanceId: String,
        bindingId: String,
        serviceId: Option[String],
        planId: Option[String]
    ): IO[Either[BrokerError, ServiceBindingResource]] =
      current(BindingKey(instanceId, bindingId)).map(
        _.filterNot(_.deleted).toRight(BrokerError.NotFound).flatMap { s =>
          s.running.map(_.kind) match {
            case Some(OperationKind.Bind)                   => Left(BrokerError.NotFound)
            case Some(OperationKind.Unbind)                 => Left(BrokerError.ConcurrencyConflict)
            case None if serviceId.exists(_ != s.serviceId) => Left(BrokerError.ServiceIdMismatch)
            case None if planId.exists(_ != s.planId)       => Left(BrokerError.PlanIdMismatch)
            case None                                       =>
              Right(
                ServiceBindingResource(
                  credentials = s.credentials,
                  syslogDrainUrl = s.syslogDrainUrl,
                  routeServiceUrl = s.routeServiceUrl,
                  parameters = s.parameters
                )
              )
          }
        }
      )

    def lastOperation(
        instanceId: String,
        bindingId: String,
        serviceId: Option[String],
        planId: Option[String],
        operationId: Option[String]
    ): IO[Either[BrokerError, LastOperationResource]] =
      current(BindingKey(instanceId, bindingId)).map { binding =>
        binding
          .flatMap(_.operation)
          .filter(op => operationId.forall(_ == op.id))
          .map(op => LastOperationResource(state = op.state, description = op.description))
          .toRight(BrokerError.NotFound)
      }

  }

}

trait ServiceBindingsService {

  import ServiceBindingsService.*

  def bind(
      instanceId: String,
      bindingId: String,
      body: ServiceBindingRequest,
      acceptsIncomplete: Boolean
  ): IO[Either[BrokerError, BindResult]]

  def unbind(
      instanceId: String,
      bindingId: String,
      serviceId: String,
      planId: String,
      acceptsIncomplete: Boolean
  ): IO[Either[BrokerError, UnbindResult]]

  def fetch(
      instanceId: String,
      bindingId: String,
      serviceId: Option[String],
      planId: Option[String]
  ): IO[Either[BrokerError, ServiceBindingResource]]

  def lastOperation(
      instanceId: String,
      bindingId: String,
      serviceId: Option[String],
      planId: Option[String],
      operationId: Option[String]
  ): IO[Either[BrokerError, LastOperationResource]]

}
