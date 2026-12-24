package service

import java.time.{Instant, OffsetDateTime, ZoneOffset}
import java.util.UUID

import scala.concurrent.duration.*

import cats.effect.{IO, Resource}

import domain.given
import openservicebroker.model.LastOperationResource.State as OpState
import openservicebroker.model.Plan
import skunk.*
import skunk.codec.all.*
import skunk.data.Completion

type SessionPool = Resource[IO, Session[IO]]

/**
  * The last asynchronous operation of an instance or a binding; `K` says what it does.
  */
final case class Operation[K](
    id: String,
    kind: K,
    completeAt: Instant,
    state: OpState = OpState.`in progress`,
    description: Option[String] = None
) derives CanEqual {

  def isRunning: Boolean = state == OpState.`in progress`

  /**
    * Its time is over, but it isn't recorded as succeeded yet.
    */
  def isDue(now: Instant): Boolean = isRunning && !now.isBefore(completeAt)

  def succeeded: Operation[K] = copy(state = OpState.succeeded)

}

object Operation {

  /**
    * How long a simulated async operation takes to "complete".
    */
  val AsyncDelay: FiniteDuration = 2.seconds

  def start[K](kind: K): IO[Operation[K]] =
    for {
      now <- IO.realTimeInstant
      id  <- IO(UUID.randomUUID().toString)
    } yield Operation(id, kind, now.plusMillis(AsyncDelay.toMillis))

  def needsAsync(plan: Plan): Boolean = plan.maximumPollingDuration.isDefined

  /**
    * The columns operation_id, operation_kind, operation_state and operation_complete_at, which are
    * all set or all NULL.
    */
  private[service] def codec[K](kind: Codec[K]): Codec[Option[Operation[K]]] =
    (text.opt *: kind.opt *: state.opt *: instant.opt).eimap {
      case (Some(id), Some(kind), Some(state), Some(at)) =>
        Right(Some(Operation(id, kind, at, state)))
      case (None, None, None, None) => Right(None)
      case _                        => Left("Only some of the operation columns are set")
    }(op => (op.map(_.id), op.map(_.kind), op.map(_.state), op.map(_.completeAt)))

  /**
    * A text column with a fixed set of values.
    */
  private[service] def named[K](kinds: Array[K])(name: K => String): Codec[K] =
    text.eimap(s => kinds.find(name(_) == s).toRight(s"Unknown value: $s"))(name)

  private val state: Codec[OpState] = text.eimap {
    case "in progress" => Right(OpState.`in progress`)
    case "succeeded"   => Right(OpState.succeeded)
    case "failed"      => Right(OpState.failed)
    case other         => Left(s"Unknown operation_state: $other")
  } {
    case OpState.`in progress` => "in progress"
    case OpState.succeeded     => "succeeded"
    case OpState.failed        => "failed"
    // Only the generated client reads this, for a state the spec does not list; never store it.
    case OpState.`unknown_default_open_api` =>
      throw new RuntimeException("Unknown operation_state cannot be stored")
  }

  private val instant: Codec[Instant] =
    timestamptz.imap(_.toInstant)(OffsetDateTime.ofInstant(_, ZoneOffset.UTC))

  extension (session: Session[IO]) {

    /**
      * Runs an UPDATE or DELETE by key. Any other number of rows than one is a bug, and fails the
      * transaction.
      */
    private[service] def changeOneRow[A](command: Command[A], args: A): IO[Unit] =
      session.execute(command)(args).flatMap {
        case Completion.Update(1) | Completion.Delete(1) => IO.unit
        case other                                       =>
          IO.raiseError(new IllegalStateException(s"Expected to change one row, but got $other"))
      }

  }

}
