package io.ignifyr.integrationtest

import io.ignifyr.OnFhirTestContainer
import io.ignifyr.engine.config.IgnifyrConfig
import io.ignifyr.engine.model.{FhirMappingResult, FhirRepositorySinkSettings, MappedFhirResource}
import io.ignifyr.sink.fhir.FhirRepositoryWriter
import io.onfhir.definitions.common.model.Json4sSupport.formats
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.sql.Timestamp
import java.util.UUID
import scala.concurrent.Await
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.sys.process._

/** Real successful writes and read-back, across repeated jobs in one local JVM. */
class FhirWriterRepeatedWriteTest extends AnyFlatSpec with Matchers with OnFhirTestContainer {
  // Optional Windows diagnostic; normal integration runs remain platform independent.
  private def snapshotSockets(label: String): Unit = sys.env.get("IGNIFYR_SOCKET_SNAPSHOT_SCRIPT").foreach { script =>
    val result = Seq("powershell.exe", "-NoProfile", "-File", script,
      "-TestProcessId", ProcessHandle.current().pid().toString, "-Label", label).!
    require(result == 0, s"Socket snapshot failed for $label")
  }
  private def selectors: Set[String] = Thread.getAllStackTraces.keySet.asScala
    .filter(t => t.isAlive && t.getName.matches("^HttpClient-\\d+-SelectorManager$"))
    .map(_.getName).toSet

  "FHIR writer" should "reuse its client across repeated successful writes and validations" in {
    val rounds = sys.env.get("IGNIFYR_WRITE_ROUNDS").map(_.toInt).getOrElse(5)
    require(rounds >= 2 && rounds <= 100, "IGNIFYR_WRITE_ROUNDS must be between 2 and 100")
    val spark = IgnifyrConfig.sparkSession
    import spark.implicits._
    import io.ignifyr.engine.Execution.actorSystem.dispatcher
    val settings = FhirRepositorySinkSettings(onFhirClient.getBaseUrl())
    val runId = UUID.randomUUID().toString
    val ids = (1 to 80).map(i => s"leak-$runId-$i")
    val before = selectors
    var firstRunSelectors = Set.empty[String]
    snapshotSockets("baseline")

    (1 to rounds).foreach { round =>
      val rows = ids.map { id =>
        FhirMappingResult(
          jobId = s"repeat-$round", mappingTaskName = "patient", timestamp = new Timestamp(0), source = "{}",
          resourceType = Some("Patient"),
          mappedFhirResource = Some(MappedFhirResource(mappedResource = Some(
            s"""{"resourceType":"Patient","id":"$id","active":true,"name":[{"family":"Round$round"}]}"""
          )))
        )
      }.toDS().repartition(40)
      val problems = spark.sparkContext.collectionAccumulator[FhirMappingResult](s"repeat-$round")
      val writer = new FhirRepositoryWriter(settings)
      writer.validate()
      writer.write(spark, rows, problems)
      problems.value.size() shouldBe 0

      // Check every ID and the changed round marker: stale resources cannot satisfy this check.
      ids.foreach { id =>
        val resource = Await.result(onFhirClient.read("Patient", id).executeAndReturnResource(), 30.seconds)
        (resource \ "id").extract[String] shouldBe id
        (resource \ "name" \ "family").extract[Seq[String]] shouldBe Seq(s"Round$round")
      }
      val current = selectors
      info(s"Round $round: partitions=40, verified=${ids.size}, failedWrites=${problems.value.size()}, " +
        s"selectors=${current.size}, newSinceStart=${(current -- before).size}")
      // Compare identities, not just totals: GC of unrelated clients cannot mask new allocations.
      (current -- before).size should be <= 1
      if (round == 1) firstRunSelectors = current
      else (current -- firstRunSelectors) shouldBe empty
      snapshotSockets(s"round-$round")
    }
  }
}
