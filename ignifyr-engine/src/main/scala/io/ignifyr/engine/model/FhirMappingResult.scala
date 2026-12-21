package io.ignifyr.engine.model

import ch.qos.logback.more.appenders.marker.MapMarker
import io.ignifyr.engine.util.{LogTextUtil, TimeUtil}

import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.sql.Timestamp

/**
 * Base trait representing the result of a FHIR mapping process.
 */
trait BaseFhirMappingResult {

  /**
   * Identifier of the job that this mapping is performed within
   */
  val jobId: String

  /**
   * The name of the specific mapping task being executed.
   */
  val mappingTaskName: String

  /**
   * Timestamp of the result
   */
  val timestamp: Timestamp

  /**
   * A JSON serialization of the source data. The main data source is represented with the "mainSource" key,
   * while other data sources are serialized using their respective source aliases as keys.
   *
   * Example structure:
   * {
   *  "mainSource": {
   *    ... // Serialized data from the main source
   *  },
   *  "encounters": {
   *    ... // Data from encounters source
   *  },
   *  "observations": {
   *    ... // Data from observations source
   *  }
   * }
   *
   * A [[FhirMappingResult]] may leave it empty: see [[FhirMappingResult.sourceKey]].
   */
  val source: String

  /**
   * If there is a problem in the process, description of the problem
   */
  val error: Option[FhirMappingError]

  /**
   * The optional identifier for FhirMappingJobExecution object
   */
  val executionId: Option[String]

  /**
   * The optional identifier for the project under which this mapping job is being executed.
   */
  val projectId: Option[String]
}

/**
 * Case class representing the result of a FHIR mapping process, extending the base mapping result.
 * This model is designed to store the outcome of the mapping, including the generated FHIR resource.
 *
 * Each instance of `FhirMappingResult` corresponds to a single FHIR resource, regardless
 * of how many FHIR resources are created from each input row.
 *
 * If the mapping is 1-to-many, multiple instances of `FhirMappingResult` will be created from a single source row,
 * each holding one of the generated FHIR resources.
 *
 * It includes the common fields from [[BaseFhirMappingResult]], along with specific information about
 * the FHIR resource type and the serialized output of the mapped resource.
 *
 * @param resourceType       Sink-routing discriminator lifted from the mapped output JSON's `resourceType`
 *                           field: the FHIR resource type for FHIR outputs, or a target-specific type/table
 *                           name for non-FHIR outputs (flat/tabular mappings). None when the output carries
 *                           no discriminator. Sinks may use it only for routing/partitioning (e.g. the file
 *                           sink's partition-by-resource-type layout) — it is never validated against FHIR.
 * @param mappedFhirResource The mapped FHIR Resource
 * @param sourceKey          Set on the results of a source row that produced more than one result: the same key on
 *                           all of them, derived from the content of the row. Only the first of these results
 *                           carries the row in `source`; the others leave it empty, so that a row mapped to many
 *                           resources (e.g. a whole C-CDA document) is held once, not once per resource. The sink
 *                           handler finds the source of such a result again by its key when the result fails to be
 *                           written. None for a row that produced a single result, which carries its own source.
 *                           The log record of a failed result carries a key in any case: this one, or else the key
 *                           of its source (see [[FhirMappingResult.sourceKeyOf]] and [[toMapMarker]]).
 */
case class FhirMappingResult(
    jobId: String,
    mappingTaskName: String,
    timestamp: Timestamp,
    source: String,
    error: Option[FhirMappingError] = None,
    executionId: Option[String] = None,
    projectId: Option[String] = None,
    resourceType: Option[String] = None,
    mappedFhirResource: Option[MappedFhirResource] = None,
    sourceKey: Option[String] = None
) extends BaseFhirMappingResult {
  final val eventId: String = "MAPPING_RESULT"

  /**
   * Whether this result carries its source row. Only a result whose row is held by another result with the same
   * [[sourceKey]] does not.
   */
  def hasSource: Boolean = source.nonEmpty

  /**
   * The key of the source row in the log record of this result: [[sourceKey]] when the row produced several results,
   * otherwise the key of the source this result carries (see [[FhirMappingResult.sourceKeyOf]]). The log record holds
   * only the beginning of the source, so the key is what tells two rows that begin alike apart. Being the same for all
   * the results of a row, it also gathers the failures of one row. It must be computed from the whole source, before it
   * is shortened. None only if the result carries neither, i.e. if its row could not be found again.
   *
   * Lazy, so that the source, which may be megabytes long, is hashed once for both the record and the message.
   */
  @transient private lazy val loggedSourceKey: Option[String] =
    sourceKey.orElse(Option.when(hasSource)(FhirMappingResult.sourceKeyOf(source)))

  /**
   * The text logged for this result (the message of its log record): where the mapping failed, the beginning of the
   * source, the key of the source row, and the error. Long texts are shortened as in [[toMapMarker]].
   */
  override def toString: String = {
    val header = error.fold("Mapping result")(e => s"Mapping failure (${e.code})")
    val expression = mappedFhirResource.flatMap(_.mappingExpr).map(e => s" within expression '$e'").getOrElse("")
    val loggedSource =
      if (hasSource) FhirMappingResult.shortenSource(source) else "(not available)"
    s"$header for job '$jobId' and mappingTask '$mappingTaskName'$expression execution '${executionId.getOrElse("")}'!\n" +
      s"\tSource: $loggedSource" +
      loggedSourceKey.map(key => s"\n\tSource key: $key").getOrElse("") +
      error.map(e => s"\n\tError: ${FhirMappingResult.shortenText(e.description)}").getOrElse("") +
      error.flatMap(_.expression).map(e => s"\n\tExpression: ${FhirMappingResult.shortenText(e)}").getOrElse("")
  }

  /**
   * Converts the FhirMappingResult to a MapMarker, the structured log record of a failed result: it is written to the
   * audit log and, in the Enterprise Edition, shipped to Elasticsearch for the Kibana dashboards.
   *
   * The record holds the beginning of the source only ([[FhirMappingResult.LoggedSourceMaxLength]] characters), with the
   * length of the whole source (`sourceLength`) and the key of the source row (`sourceKey`). The full row is kept in the
   * erroneous-records archive when the job saves erroneous records. The error description, the error expression and
   * the mapped resource are shortened to [[FhirMappingResult.LoggedTextMaxLength]] characters. A whole row (e.g. a
   * C-CDA document of several megabytes) would make the log files grow by as much per failure, and Elasticsearch
   * rejects a record holding a keyword value longer than 32,766 bytes, which then never reaches Kibana.
   *
   * @return The MapMarker object representing the FhirMappingResult.
   */
  def toMapMarker: MapMarker = {
    // create a new HashMap to store the marker attributes
    val markerMap: java.util.Map[String, Any] = new java.util.HashMap[String, Any]()
    // add attributes to the marker map
    markerMap.put("jobId", jobId)
    markerMap.put("projectId", projectId.getOrElse(""))
    markerMap.put("executionId", executionId.getOrElse(""))
    markerMap.put("mappingTaskName", mappingTaskName)
    markerMap.put("mappingExpr", mappedFhirResource.flatMap(_.mappingExpr).orNull)
    // The dashboards group the failures by these values: keep them present, as empty strings rather than missing.
    markerMap.put("source", FhirMappingResult.shortenSource(source))
    markerMap.put("sourceLength", source.length)
    markerMap.put("sourceKey", loggedSourceKey.getOrElse(""))
    markerMap.put("errorCode", error.map(_.code).getOrElse(""))
    markerMap.put("errorDesc", error.map(e => FhirMappingResult.shortenText(e.description)).getOrElse(""))
    markerMap.put("errorExpr", error.flatMap(_.expression).map(FhirMappingResult.shortenText).getOrElse(""))
    markerMap.put("eventId", eventId)
    // Set the result to "STARTED" to ensure proper display in the Kibana dashboard,
    // preventing the display of a "-" in the relevant column when the result is not yet available.
    markerMap.put("result", FhirMappingJobResult.STARTED)
    // The current timestamp is automatically added to the log entry when it is sent to Elasticsearch or written to a file.
    // As a result, there is no need to manually add a "@timestamp" field.
    // However, during the process of writing the log to Elasticsearch, the timestamp is rounded, resulting in a loss of precision.
    // For example, "2024-08-28_13:54:44.740" may be rounded to "2024-08-28_13:54:44.000" in Elasticsearch.
    // This rounding leads to the loss of crucial millisecond information, which is important for accurately sorting logs.
    markerMap.put("@timestamp", TimeUtil.getCurrentISOTime)
    // add mappedResource to the marker map if error code is INVALID_RESOURCE
    if (error.exists(_.code == FhirMappingErrorCodes.INVALID_RESOURCE))
      mappedFhirResource
        .flatMap(_.mappedResource)
        .foreach(resource => markerMap.put("mappedResource", FhirMappingResult.shortenText(resource)))
    // create a new MapMarker using the marker map
    new MapMarker("marker", markerMap)
  }
}

object FhirMappingResult {

  /**
   * The length (in characters) the source of a result is shortened to in its log record. It keeps the record small
   * and the "Source" column of the Kibana dashboard readable; the full row is in the erroneous-records archive.
   */
  final val LoggedSourceMaxLength: Int = 2000

  /**
   * The length (in characters) the other long texts of a result (error description, error expression, mapped
   * resource) are shortened to in its log record. It stays below the `ignore_above` of 8,191 characters the Enterprise
   * index template sets on keyword fields, so that a shortened value is still indexed and shown in Kibana.
   */
  final val LoggedTextMaxLength: Int = 8000

  /**
   * The key of a source row: a hash of its serialization. It is derived from the content rather than counted, so that
   * it stays the same when Spark computes a partition of the results again (e.g. after losing a cached block), and two
   * results with the same key always have the same source.
   *
   * @param source The serialized row
   * @return The first 128 bits of the SHA-256 digest of the row, as 32 hexadecimal digits
   */
  def sourceKeyOf(source: String): String =
    MessageDigest
      .getInstance("SHA-256")
      .digest(source.getBytes(StandardCharsets.UTF_8))
      .take(16)
      .map(b => f"$b%02x")
      .mkString

  private def shortenSource(source: String): String = LogTextUtil.shorten(source, LoggedSourceMaxLength)

  private def shortenText(text: String): String = LogTextUtil.shorten(text, LoggedTextMaxLength)
}

/**
 * Represents the result of the mapping process for a single source row, storing the generated FHIR resources.
 * Each source row corresponds to one instance of `FhirMappingResultsForInput`. If the mapping process is
 * 1-to-many, the `mappedFhirResources` field contains all the FHIR resources created from the single source row.
 *
 * In addition to the common fields from [[BaseFhirMappingResult]], it includes a collection of mapped
 * FHIR resources, which represent the outcome of the mapping process for each input source.
 *
 * @param mappedFhirResources List of mapped FHIR resources. This is used to group mapped resources by input row.
 */
case class FhirMappingResultsForInput(
    jobId: String,
    mappingTaskName: String,
    timestamp: Timestamp,
    source: String,
    error: Option[FhirMappingError] = None,
    executionId: Option[String] = None,
    projectId: Option[String] = None,
    mappedFhirResources: Seq[MappedFhirResource] = Seq.empty
) extends BaseFhirMappingResult

/**
 * Description of the error occurred during the mapping process
 *
 * @param code        Code for the error (category)
 * @param description Description of the problem
 * @param expression  Mapping expression that problem is occurred (e.g. FHIR Path expression)
 */
case class FhirMappingError(code: String, description: String, expression: Option[String] = None)

/**
 * List of error codes in the mapping process
 */
object FhirMappingErrorCodes {
  // If the input data is invalid (not conforming to given schema)
  final val INVALID_INPUT = "invalid_input"
  // If the mapping process is timed out
  final val MAPPING_TIMEOUT = "mapping_timeout"
  // If there is any problem during execution of mapping expressions
  final val MAPPING_ERROR = "mapping_error"
  // FHIR server rejects the resource creation as it is invalid
  final val INVALID_RESOURCE = "invalid_resource"
  // Timeout in FHIR interaction to create the resource
  final val FHIR_API_TIMEOUT = "fhir_api_timeout"
  // Problem in Terminology or Identity service interactions
  final val SERVICE_PROBLEM = "service_error"

  final val UNEXPECTED_PROBLEM = "unexpected_problem"
}

/**
 * Mapped FHIR resources model after the mapping process, only used for mapping testing feature
 *
 * @param mappingExpr     Mapping expression name that this mapping is based on
 * @param mappedResource  JSON serialization of the FHIR resource generated via the mapping
 * @param fhirInteraction FHIR interaction details
 */
case class MappedFhirResource(
    mappingExpr: Option[String] = None,
    mappedResource: Option[String] = None,
    fhirInteraction: Option[FhirInteraction] = None
)

object FhirMappingResultConverter {

  /**
   * The key grouping the results of one source row: the [[FhirMappingResult.sourceKey]] shared by the results of a row
   * that produced several, otherwise the source carried by the row's single result.
   */
  def rowKeyOf(result: FhirMappingResult): String = result.sourceKey.getOrElse(result.source)

  /**
   * Converts the results of one source row, grouped by [[rowKeyOf]], into a FhirMappingResultsForInput instance. The
   * source is taken from the result that carries it.
   *
   * @param iter The mapping results of the row.
   * @return A FhirMappingResultsForInput containing the aggregated results.
   * @throws IllegalArgumentException if the iterator is empty or none of the results carries the source.
   */
  def convertRowResultsToFhirMappingResultsForInput(iter: Iterator[FhirMappingResult]): FhirMappingResultsForInput = {
    val results = iter.toSeq
    val source = results
      .find(_.hasSource)
      .getOrElse(throw new IllegalArgumentException("None of the mapping results carries the source of the row!"))
      .source
    convertToFhirMappingResultsForInput(source, results.iterator)
  }

  /**
   * Converts a group of FHIR mapping results into a FhirMappingResultsForInput instance.
   * This method aggregates the individual mapping results for a specific input source.
   *
   * @param source The input source corresponding to the group of FHIR mapping results.
   * @param iter   An iterator of FhirMappingResult instances representing the mapping results for this source.
   * @return A FhirMappingResultsForInput containing the aggregated results.
   * @throws IllegalArgumentException if the iterator is empty.
   */
  def convertToFhirMappingResultsForInput(
      source: String,
      iter: Iterator[FhirMappingResult]
  ): FhirMappingResultsForInput = {
    // Convert the iterator to a sequence
    val results: Seq[FhirMappingResult] = iter.toSeq

    // Ensure there is at least one result
    val firstResult = results.headOption.getOrElse(
      throw new IllegalArgumentException("There is no mapping result to convert!")
    )

    // Create FhirMappingResultsForInput with the grouped results
    FhirMappingResultsForInput(
      jobId = firstResult.jobId,
      mappingTaskName = firstResult.mappingTaskName,
      timestamp = firstResult.timestamp,
      source = source, // Set the source for the aggregated results
      error = firstResult.error,
      executionId = firstResult.executionId,
      projectId = firstResult.projectId,
      mappedFhirResources = results.flatMap(_.mappedFhirResource)
    )
  }
}
