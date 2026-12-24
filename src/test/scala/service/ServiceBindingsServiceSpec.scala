package service

import cats.effect.IO
import cats.syntax.all.*

import domain.given
import munit.CatsEffectSuite
import openservicebroker.model.LastOperationResource.State as OpState
import service.ServiceBindingsService.*

class ServiceBindingsServiceSpec extends CatsEffectSuite with BrokerFixture {

  private def instance(broker: Broker, plan: String): IO[Unit] =
    broker.instances.provision("i", provisionBody(plan), true) *>
      broker.database.finishOperations("service_instances")

  brokerTest("a binding returns credentials, and the same ones when it is asked for again") {
    broker =>
      for {
        _       <- instance(broker, SyncPlan)
        created <- broker.bindings.bind("i", "b", bindBody(SyncPlan), false)
        again   <- broker.bindings.bind("i", "b", bindBody(SyncPlan), false)
        other   <- broker.bindings.bind("i", "b", bindBody(SyncPlan, size(2)), false)
        fetched <- broker.bindings.fetch("i", "b", None, None)
      } yield {
        val credentials = created.toOption.collect { case BindResult.Created(r) => r.credentials }
        assert(credentials.flatten.isDefined, created)
        assertEquals(
          again.toOption.collect { case BindResult.AlreadyExists(r) => r.credentials },
          credentials
        )
        assert(other.left.exists(_.code == "Conflict"), other)
        assertEquals(fetched.toOption.map(_.credentials), credentials)
      }
  }

  brokerTest("many identical bind requests at once create one binding and none fails") { broker =>
    for {
      _       <- instance(broker, SyncPlan)
      results <- List
                   .fill(20)(broker.bindings.bind("i", "b", bindBody(SyncPlan), false))
                   .parSequence
    } yield {
      val created = results.count {
        case Right(_: BindResult.Created) => true
        case _                            => false
      }
      assertEquals((created, results.count(_.isRight)), (1, 20))
    }
  }

  brokerTest("a binding that takes time has its credentials once it has ended") { broker =>
    for {
      _       <- instance(broker, AsyncPlan)
      first   <- broker.bindings.bind("i", "b", bindBody(AsyncPlan), true)
      again   <- broker.bindings.bind("i", "b", bindBody(AsyncPlan), true)
      running <- broker.bindings.fetch("i", "b", None, None)
      _       <- broker.database.finishOperations("service_bindings")
      last    <- broker.bindings.lastOperation("i", "b", None, None, None)
      fetched <- broker.bindings.fetch("i", "b", None, None)
    } yield {
      assert(operationOf(first).isDefined, first)
      assertEquals(operationOf(again), operationOf(first))
      assertEquals(running.left.map(_.code), Left("NotFound"))
      assertEquals(last.map(_.state), Right(OpState.succeeded))
      assert(fetched.exists(_.credentials.isDefined), fetched)
    }
  }

  brokerTest("binding to an instance that doesn't exist conflicts") { broker =>
    broker.bindings
      .bind("i", "b", bindBody(SyncPlan), false)
      .map(result => assertEquals(result.left.map(_.code), Left("Conflict")))
  }

  brokerTest("binding while the instance is deprovisioned conflicts or binds, and never fails") {
    broker =>
      (1 to 20).toList.traverse_ { n =>
        val id = s"i$n"
        for {
          _     <- broker.instances.provision(id, provisionBody(SyncPlan), false)
          bound <- (
                     broker.bindings.bind(id, "b", bindBody(SyncPlan), false),
                     broker.instances.deprovision(id, ServiceId, SyncPlan, false)
                   ).parMapN((bound, _) => bound)
        } yield assert(bound.fold(_.code == "Conflict", _ => true), bound)
      }
  }

  brokerTest("unbinding again while the first request runs returns its operation, then is gone") {
    broker =>
      val unbind = broker.bindings.unbind("i", "b", ServiceId, AsyncPlan, true)
      for {
        _     <- instance(broker, AsyncPlan)
        _     <- broker.bindings.bind("i", "b", bindBody(AsyncPlan), true)
        _     <- broker.database.finishOperations("service_bindings")
        first <- unbind
        again <- unbind
        _     <- broker.database.finishOperations("service_bindings")
        gone  <- unbind
      } yield {
        assert(first.isRight, first)
        assertEquals(unbindOperationOf(again), unbindOperationOf(first))
        assertEquals(gone.left.map(_.code), Left("Gone"))
      }
  }

  private def operationOf(result: Either[domain.BrokerError, BindResult]): Option[String] =
    result.toOption.collect { case BindResult.Accepted(op) => op }.flatten

  private def unbindOperationOf(result: Either[domain.BrokerError, UnbindResult]): Option[String] =
    result.toOption.collect { case UnbindResult.Accepted(op) => op }.flatten

}
