package service

import java.util.concurrent.atomic.AtomicInteger
import java.util.UUID

import scala.util.Using

import cats.effect.{IO, Resource}

import javax.sql.DataSource
import org.flywaydb.core.Flyway
import org.postgresql.ds.PGSimpleDataSource
import org.testcontainers.postgresql.PostgreSQLContainer
import org.testcontainers.utility.DockerImageName
import org.typelevel.otel4s.metrics.MeterProvider
import org.typelevel.otel4s.trace.TracerProvider
import skunk.Session

/**
  * A database of its own for one test, on a PostgreSQL that this JVM starts once, in Docker.
  */
final class TestDatabase private (name: String, val pool: Resource[IO, Session[IO]]) {

  /**
    * Runs SQL that the services have no operation for, and returns the number of changed rows.
    */
  def execute(sql: String): IO[Int] = IO.blocking(TestDatabase.execute(name, sql))

  def count(sql: String): IO[Int] = IO.blocking(TestDatabase.count(name, sql))

  /**
    * Moves every running operation's end into the past, instead of waiting for it.
    */
  def finishOperations(table: "service_instances" | "service_bindings"): IO[Unit] =
    execute(
      s"UPDATE $table SET operation_complete_at = now() - interval '1 second' WHERE operation_id IS NOT NULL"
    ).void

}

object TestDatabase {

  private val User     = "postgres"
  private val Password = UUID.randomUUID().toString // Docker opens the port to the local network
  private val Template = "broker"
  private val number   = AtomicInteger()

  // By tag and digest, so that it doesn't change by itself. Dependabot doesn't read it: update it
  // together with the PostgreSQL version that production uses.
  private val Image =
    "postgres:19.0-alpine@sha256:6b82e2d3451fb17269ec8993e3aaad8e02f8d729c8c207a0a3cb83a3e938b6b8"

  private lazy val server: PostgreSQLContainer = {
    val container =
      PostgreSQLContainer(DockerImageName.parse(Image).asCompatibleSubstituteFor("postgres"))
        .withUsername(User)
        .withDatabaseName(User)
        .withPassword(Password)
    // Without fsync, which only protects against a crash; many tests connect at once.
    container.setCommand("postgres", "-c", "fsync=off", "-c", "max_connections=300")
    container.start()
    container
  }

  private def port: Int = server.getMappedPort(PostgreSQLContainer.POSTGRESQL_PORT)

  private def dataSource(database: String): DataSource = {
    val source = PGSimpleDataSource()
    source.setServerNames(Array(server.getHost))
    source.setPortNumbers(Array(port))
    source.setDatabaseName(database)
    source.setUser(User)
    source.setPassword(Password)
    source
  }

  // The real migrations run once; copying the result is much faster than migrating for each test.
  private lazy val template: String = {
    val _ = execute(User, s"CREATE DATABASE $Template")
    val _ = Flyway
      .configure()
      .dataSource(dataSource(Template))
      .locations("classpath:migrations")
      .load()
      .migrate()
    // A database with an open connection can't be copied, so nobody may connect to it any more.
    val _ = execute(User, s"ALTER DATABASE $Template WITH ALLOW_CONNECTIONS false")
    Template
  }

  /**
    * Starts the server, which on a computer's first run downloads the image.
    */
  def start(): Unit = synchronized { val _ = template }

  val resource: Resource[IO, TestDatabase] = {
    given TracerProvider[IO] = TracerProvider.noop
    given MeterProvider[IO]  = MeterProvider.noop
    for {
      name <- Resource.make(IO.blocking(create()))(name =>
                IO.blocking(execute(User, s"DROP DATABASE $name WITH (FORCE)")).void
              )
      pool <- Session
                .Builder[IO]
                .withHost(server.getHost)
                .withPort(port)
                .withUserAndPassword(User, Password)
                .withDatabase(name)
                .pooled(10)
    } yield new TestDatabase(name, pool)
  }

  private def create(): String = synchronized {
    val name = s"test_${number.incrementAndGet()}"
    val _    = execute(User, s"CREATE DATABASE $name TEMPLATE $template")
    name
  }

  private def execute(database: String, sql: String): Int =
    Using.resource(dataSource(database).getConnection()) { connection =>
      Using.resource(connection.createStatement())(_.executeUpdate(sql))
    }

  private def count(database: String, sql: String): Int =
    Using.resource(dataSource(database).getConnection()) { connection =>
      Using.resource(connection.createStatement()) { statement =>
        val rows = statement.executeQuery(sql)
        val _    = rows.next()
        rows.getInt(1)
      }
    }

}
