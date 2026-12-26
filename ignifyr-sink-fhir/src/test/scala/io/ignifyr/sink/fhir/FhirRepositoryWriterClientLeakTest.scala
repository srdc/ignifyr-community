package io.ignifyr.sink.fhir

import io.ignifyr.FhirMappingResultFixtures
import io.ignifyr.engine.config.IgnifyrConfig
import io.ignifyr.engine.model.{FhirMappingResult, FhirRepositorySinkSettings}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.jdk.CollectionConverters._

/**
 * Reproduces per-partition HTTP client allocation by counting live SelectorManager threads.
 * No FHIR server is required: requests target an unreachable local port and failed writes
 * are recorded in the problems accumulator. Run with local Spark so tasks share this JVM.
 * Garbage collection during the write can reduce the measured thread increase.
 */
class FhirRepositoryWriterClientLeakTest extends AnyFlatSpec with Matchers {

  private val NumPartitions = 40
  private val unreachableFhirRepoUrl = "http://127.0.0.1:1/fhir"
  private val SelectorManagerThread = "^HttpClient-\\d+-SelectorManager$".r

  private def liveHttpClientSelectorThreads(): Int =
    Thread.getAllStackTraces.keySet.asScala.count(t => t.isAlive && SelectorManagerThread.matches(t.getName))

  "FhirRepositoryWriter.write" should "not leave an HTTP client (and its selector thread) behind per partition" in {
    val spark = IgnifyrConfig.sparkSession
    val results = FhirMappingResultFixtures.sampleFhirMappingResults(spark)
    val sample = results.collect().toSeq
    val partitioned = spark
      .createDataset(Seq.fill(NumPartitions)(sample).flatten)(results.encoder)
      .repartition(NumPartitions)
    val problems = spark.sparkContext.collectionAccumulator[FhirMappingResult]("fhirWriterProblems")
    val writer = new FhirRepositoryWriter(FhirRepositorySinkSettings(fhirRepoUrl = unreachableFhirRepoUrl))

    val before = liveHttpClientSelectorThreads()
    writer.write(spark, partitioned, problems)
    val after = liveHttpClientSelectorThreads()

    info(s"SelectorManager threads: before=$before, after=$after, delta=${after - before}")

    withClue(s"every input must be reported as a failed write against the unreachable URL: ") {
      problems.value.size() shouldBe partitioned.count()
    }
    withClue(s"live HttpClient SelectorManager threads before: $before, after: $after: ") {
      (after - before) should be <= 1
    }

    val secondProblems = spark.sparkContext.collectionAccumulator[FhirMappingResult]("fhirWriterProblemsSecondRun")
    val secondWriter = new FhirRepositoryWriter(FhirRepositorySinkSettings(fhirRepoUrl = unreachableFhirRepoUrl))
    secondWriter.write(spark, partitioned, secondProblems)
    val afterSecondWrite = liveHttpClientSelectorThreads()
    info(s"Second write: before=$after, after=$afterSecondWrite, delta=${afterSecondWrite - after}")
    secondProblems.value.size() shouldBe partitioned.count()
    withClue("a second writer with the same settings must reuse the existing client: ") {
      (afterSecondWrite - after) should be <= 0
    }
  }
}
