package io.ignifyr.test.engine.model

import io.ignifyr.engine.model.{FhirMappingError, FhirMappingErrorCodes, FhirMappingResult, MappedFhirResource}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.sql.Timestamp
import java.time.Instant
import scala.jdk.CollectionConverters._

/**
 * The log record of a failed mapping result (its marker and its message) holds the beginning of the source only, with
 * its length and the key of its row, and shortens the other long texts.
 */
class FhirMappingResultTest extends AnyFlatSpec with Matchers {

  private val timestamp = Timestamp.from(Instant.parse("2026-12-21T10:00:00Z"))

  private def result(
      source: String,
      error: Option[FhirMappingError] = Some(
        FhirMappingError(FhirMappingErrorCodes.MAPPING_ERROR, "The mapping failed.", Some("observation"))
      ),
      mappedResource: Option[String] = None,
      sourceKey: Option[String] = None
  ): FhirMappingResult =
    FhirMappingResult(
      jobId = "job",
      mappingTaskName = "task",
      timestamp = timestamp,
      source = source,
      error = error,
      executionId = Some("execution"),
      mappedFhirResource = mappedResource.map(r => MappedFhirResource(Some("observation"), Some(r))),
      sourceKey = sourceKey
    )

  private def markerOf(result: FhirMappingResult): Map[String, Any] = result.toMapMarker.getMap.asScala.toMap

  /** A serialized row of about 7.6 MB, like a whole C-CDA document */
  private val largeSource = s"""{"mainSource":{"ClinicalDocument":"${"x" * 7600000}"}}"""

  "The log record of a mapping result" should "hold the beginning of a long source, its length and its key" in {
    val marker = markerOf(result(largeSource))
    val loggedSource = marker("source").asInstanceOf[String]
    loggedSource should have length FhirMappingResult.LoggedSourceMaxLength
    loggedSource should startWith("""{"mainSource":{"ClinicalDocument":"xxx""")
    loggedSource should endWith(s" ... (shortened, ${largeSource.length} characters in total)")
    marker("sourceLength") shouldBe largeSource.length
    marker("sourceKey") shouldBe FhirMappingResult.sourceKeyOf(largeSource)
  }

  it should "hold a short source as it is" in {
    val source = """{"mainSource":{"pid":"p1"}}"""
    val marker = markerOf(result(source))
    marker("source") shouldBe source
    marker("sourceLength") shouldBe source.length
    marker("sourceKey") shouldBe FhirMappingResult.sourceKeyOf(source)
  }

  it should "tell apart two rows that begin alike" in {
    val common = "y" * (2 * FhirMappingResult.LoggedSourceMaxLength)
    val first = markerOf(result(s"""{"mainSource":{"a":"$common","id":"1"}}"""))
    val second = markerOf(result(s"""{"mainSource":{"a":"$common","id":"2"}}"""))
    first("source") shouldBe second("source")
    first("sourceKey") should not be second("sourceKey")
  }

  it should "carry the key shared by the results of a row that produced several" in {
    val source = """{"mainSource":{"pid":"p1"}}"""
    val key = FhirMappingResult.sourceKeyOf(source)
    // the result that keeps the source of the row, or one whose source the sink handler gave back
    markerOf(result(source, sourceKey = Some(key)))("sourceKey") shouldBe key
    // a result whose source could not be found again
    val withoutSource = result("", sourceKey = Some(key))
    val marker = markerOf(withoutSource)
    marker("source") shouldBe ""
    marker("sourceLength") shouldBe 0
    marker("sourceKey") shouldBe key
    withoutSource.toString should include("\tSource: (not available)\n\tSource key: " + key)
  }

  it should "shorten the error description, the error expression and the mapped resource" in {
    val longText = "z" * 100000
    val rejected = result(
      """{"mainSource":{"pid":"p1"}}""",
      error = Some(FhirMappingError(FhirMappingErrorCodes.INVALID_RESOURCE, longText, Some(longText))),
      mappedResource = Some(longText)
    )
    val marker = markerOf(rejected)
    Seq("errorDesc", "errorExpr", "mappedResource").foreach { field =>
      val value = marker(field).asInstanceOf[String]
      value should have length FhirMappingResult.LoggedTextMaxLength
      value should endWith(" ... (shortened, 100000 characters in total)")
    }
    marker("errorCode") shouldBe FhirMappingErrorCodes.INVALID_RESOURCE
  }

  it should "hold the mapped resource for a rejected resource only" in {
    val marker =
      markerOf(result("""{"mainSource":{"pid":"p1"}}""", mappedResource = Some("""{"resourceType":"Observation"}""")))
    marker should not contain key("mappedResource")
    marker("errorCode") shouldBe FhirMappingErrorCodes.MAPPING_ERROR
    marker("errorDesc") shouldBe "The mapping failed."
    marker("errorExpr") shouldBe "observation"
    marker("eventId") shouldBe "MAPPING_RESULT"
    marker("executionId") shouldBe "execution"
  }

  "The log message of a mapping result" should "hold the same shortened texts as its record" in {
    val message = result(largeSource).toString
    message should startWith("Mapping failure (mapping_error) for job 'job' and mappingTask 'task'")
    message should include(s"\tSource: ${markerOf(result(largeSource))("source")}\n")
    message should include(s"\tSource key: ${FhirMappingResult.sourceKeyOf(largeSource)}\n")
    message should include("\tError: The mapping failed.\n\tExpression: observation")
    message.length should be < 3 * FhirMappingResult.LoggedSourceMaxLength
  }

  it should "describe a result without an error" in {
    val source = """{"mainSource":{"pid":"p1"}}"""
    val successful = result(source, error = None)
    successful.toString shouldBe
      s"Mapping result for job 'job' and mappingTask 'task' execution 'execution'!\n\tSource: $source\n" +
      s"\tSource key: ${FhirMappingResult.sourceKeyOf(source)}"
    markerOf(successful)("errorCode") shouldBe ""
  }

  "FhirMappingResult.sourceKeyOf" should "give 32 hexadecimal digits that depend on the content only" in {
    val key = FhirMappingResult.sourceKeyOf("""{"mainSource":{"pid":"p1"}}""")
    key should fullyMatch regex "[0-9a-f]{32}"
    FhirMappingResult.sourceKeyOf("""{"mainSource":{"pid":"p1"}}""") shouldBe key
    FhirMappingResult.sourceKeyOf("""{"mainSource":{"pid":"p2"}}""") should not be key
  }
}
