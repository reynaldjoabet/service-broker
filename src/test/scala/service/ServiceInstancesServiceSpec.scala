package service

import cats.syntax.all.*

import domain.given
import domain.BrokerError
import munit.CatsEffectSuite
import openservicebroker.model.LastOperationResource.State as OpState
import service.ServiceInstancesService.*

class ServiceInstancesServiceSpec extends CatsEffectSuite with BrokerFixture {

  brokerTest("a provisioned instance is stored and can be fetched") { broker =>
    for {
      created <- broker.instances.provision("i", provisionBody(SyncPlan, size(1)), false)
      fetched <- broker.instances.fetch("i", None, None)
    } yield {
      assert(created.exists { case _: ProvisionResult.Created => true; case _ => false }, created)
      assertEquals(fetched.map(_.parameters), Right(size(1)))
    }
  }

  brokerTest("the same provision request again answers that it exists, another one conflicts") {
    broker =>
      for {
        _     <- broker.instances.provision("i", provisionBody(SyncPlan, size(1)), false)
        same  <- broker.instances.provision("i", provisionBody(SyncPlan, size(1)), false)
        other <- broker.instances.provision("i", provisionBody(SyncPlan, size(2)), false)
      } yield {
        assert(same.exists { case _: ProvisionResult.AlreadyExists => true; case _ => false }, same)
        assert(other.left.exists(_.code == "Conflict"), other)
      }
  }

  brokerTest("many identical provision requests at once create one instance and none fails") {
    broker =>
      for {
        results <- List
                     .fill(20)(broker.instances.provision("i", provisionBody(SyncPlan), false))
                     .parSequence
      } yield {
        val created = results.count {
          case Right(_: ProvisionResult.Created) => true
          case _                                 => false
        }
        assertEquals((created, results.count(_.isRight)), (1, 20))
      }
  }

  brokerTest("a provision request sent again while the first one runs returns its operation") {
    broker =>
      for {
        first <- broker.instances.provision("i", provisionBody(AsyncPlan), true).map(operationOf)
        again <- broker.instances.provision("i", provisionBody(AsyncPlan), true).map(operationOf)
        other <- broker.instances.provision("i", provisionBody(AsyncPlan, size(2)), true)
      } yield {
        assert(first.isDefined)
        assertEquals(again, first)
        assert(other.left.exists(_.code == "Conflict"), other)
      }
  }

  brokerTest("an instance that is being provisioned isn't found, and is once that has ended") {
    broker =>
      for {
        _       <- broker.instances.provision("i", provisionBody(AsyncPlan), true)
        running <- broker.instances.fetch("i", None, None)
        _       <- broker.database.finishOperations("service_instances")
        last    <- broker.instances.lastOperation("i", None, None, None)
        done    <- broker.instances.fetch("i", None, None)
      } yield {
        assertEquals(running.left.map(_.code), Left("NotFound"))
        assertEquals(last.map(_.state), Right(OpState.succeeded))
        assert(done.isRight, done)
      }
  }

  brokerTest("a plan that takes time is refused when the client can't wait") { broker =>
    broker.instances
      .provision("i", provisionBody(AsyncPlan), false)
      .map(result => assertEquals(result.left.map(_.code), Left("AsyncRequired")))
  }

  brokerTest("two updates at once of different fields are both kept") { broker =>
    // Repeated, because a lost update needs the two transactions to overlap.
    (1 to 20).toList.traverse_ { n =>
      val id = s"i$n"
      for {
        _ <- broker.instances.provision(id, provisionBody(SyncPlan, size(1)), false)
        _ <- (
               broker.instances.update(id, updateBody(plan = Some(OtherPlan)), false),
               broker.instances.update(id, updateBody(parameters = size(2)), false)
             ).parTupled
        fetched <- broker.instances.fetch(id, None, None)
      } yield assertEquals(
        fetched.map(r => (r.planId, r.parameters)),
        Right((Some(OtherPlan), size(2)))
      )
    }
  }

  brokerTest("an update is refused while another one runs, and returns its operation if repeated") {
    broker =>
      for {
        _     <- broker.instances.provision("i", provisionBody(SyncPlan), false)
        first <- broker.instances.update("i", updateBody(plan = Some(AsyncPlan)), true)
        again <- broker.instances.update("i", updateBody(plan = Some(AsyncPlan)), true)
        other <- broker.instances.update("i", updateBody(parameters = size(3)), true)
        fetch <- broker.instances.fetch("i", None, None)
      } yield {
        assertEquals(updateOperationOf(again), updateOperationOf(first))
        assert(updateOperationOf(first).isDefined, first)
        assertEquals(other.left.map(_.code), Left("ConcurrencyError"))
        assertEquals(fetch.left.map(_.code), Left("ConcurrencyError"))
      }
  }

  brokerTest("a deprovision request sent again while the first one runs returns its operation") {
    broker =>
      val deprovision = broker.instances.deprovision("i", ServiceId, AsyncPlan, true)
      for {
        _       <- broker.instances.provision("i", provisionBody(AsyncPlan), true)
        _       <- broker.database.finishOperations("service_instances")
        first   <- deprovision
        again   <- deprovision
        blocked <- broker.instances.provision("i", provisionBody(AsyncPlan), true)
        _       <- broker.database.finishOperations("service_instances")
        gone    <- deprovision
      } yield {
        assert(first.isRight, first)
        assertEquals(deprovisionOperationOf(again), deprovisionOperationOf(first))
        assertEquals(blocked.left.map(_.code), Left("ConcurrencyError"))
        assertEquals(gone.left.map(_.code), Left("Gone"))
      }
  }

  brokerTest("the id of a deprovisioned instance can be used again, without its old bindings") {
    broker =>
      for {
        _        <- broker.instances.provision("i", provisionBody(AsyncPlan), true)
        _        <- broker.database.finishOperations("service_instances")
        _        <- broker.bindings.bind("i", "b", bindBody(AsyncPlan), true)
        _        <- broker.instances.deprovision("i", ServiceId, AsyncPlan, true)
        _        <- broker.database.finishOperations("service_instances")
        created  <- broker.instances.provision("i", provisionBody(SyncPlan), false)
        bindings <- broker.database.count("SELECT count(*) FROM service_bindings")
      } yield {
        assert(created.exists { case _: ProvisionResult.Created => true; case _ => false }, created)
        assertEquals(bindings, 0)
      }
  }

  brokerTest("deprovisioning checks the service and the plan, and works once") { broker =>
    for {
      _       <- broker.instances.provision("i", provisionBody(SyncPlan), false)
      service <- broker.instances.deprovision("i", "another", SyncPlan, false)
      plan    <- broker.instances.deprovision("i", ServiceId, OtherPlan, false)
      results <- List
                   .fill(10)(broker.instances.deprovision("i", ServiceId, SyncPlan, false))
                   .parSequence
    } yield {
      assertEquals(service.left.map(_.description), Left(BrokerError.ServiceIdMismatch.description))
      assertEquals(plan.left.map(_.description), Left(BrokerError.PlanIdMismatch.description))
      assertEquals(results.count(_.isRight), 1)
      assertEquals(results.count(_.left.exists(_.code == "Gone")), 9)
    }
  }

  brokerTest("the database refuses an unknown operation state and a half-filled operation") {
    broker =>
      for {
        _       <- broker.instances.provision("i", provisionBody(AsyncPlan), true)
        unknown <- broker.database
                     .execute("UPDATE service_instances SET operation_state = 'unknown'")
                     .attempt
        partial <- broker.database
                     .execute("UPDATE service_instances SET operation_kind = NULL")
                     .attempt
      } yield {
        assert(unknown.left.exists(_.getMessage.contains("_operation_state")), unknown)
        assert(partial.left.exists(_.getMessage.contains("_operation_complete")), partial)
      }
  }

  private def operationOf(result: Either[BrokerError, ProvisionResult]): Option[String] =
    result.toOption.collect { case ProvisionResult.Accepted(op) => op.operation }.flatten

  private def updateOperationOf(result: Either[BrokerError, UpdateResult]): Option[String] =
    result.toOption.collect { case UpdateResult.Accepted(op) => op }.flatten

  private def deprovisionOperationOf(
      result: Either[BrokerError, DeprovisionResult]
  ): Option[String] =
    result.toOption.collect { case DeprovisionResult.Accepted(op) => op }.flatten

}
