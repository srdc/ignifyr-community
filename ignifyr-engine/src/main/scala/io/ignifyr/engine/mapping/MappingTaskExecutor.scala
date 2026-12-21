package io.ignifyr.engine.mapping

import com.typesafe.scalalogging.Logger
import io.onfhir.api.client.FhirClientException
import io.onfhir.expression.FhirExpressionException
import io.onfhir.path.FhirPathException
import org.json4s.jackson.Serialization
import io.onfhir.definitions.common.model.Json4sSupport.formats
import io.ignifyr.common.util.ExceptionUtil
import io.ignifyr.engine.config.IgnifyrConfig
import io.ignifyr.engine.data.read.SourceHandler
import io.ignifyr.engine.model.exception.FhirMappingException
import io.ignifyr.engine.model.{FhirMappingError, FhirMappingErrorCodes, FhirMappingResult, MappedFhirResource}
import org.apache.spark.sql.{DataFrame, Dataset, Row, SparkSession}
import org.json4s.JsonAST.{JArray, JObject, JValue}
import org.json4s.JsonDSL._

import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.sql.Timestamp
import java.time.Instant
import java.util.concurrent.TimeoutException
import scala.concurrent.Await
import scala.jdk.CollectionConverters.ListHasAsScala

object MappingTaskExecutor {

  private val logger: Logger = Logger(this.getClass)

  /**
   * Convert input row for mapping to JObject
   *
   * @param row Row to be converted to JObject
   * @return
   */
  def convertRowToJObject(row: Row): JObject = {
    // Row class of Spark has a private method (jsonValue) which transforms a Row into a json4s JObject.
    // We hacked the class to make it accessible and used it to covert a Row into JObject.
    val method = row.getClass.getSuperclass.getInterfaces.apply(0).getMethod("jsonValue")
    method.setAccessible(true)
    method.invoke(row).asInstanceOf[JObject]
  }

  /**
   * Executing the mapping and returning the dataframe for FHIR resources
   *
   * @param spark              Spark session
   * @param df                 DataFrame to be mapped
   * @param fhirMappingService Mapping service for a specific FhirMapping together with contextual data and mapping scripts
   * @param executionId        Id of FhirMappingJobExecution object
   * @return
   */
  def executeMapping(
      spark: SparkSession,
      df: DataFrame,
      fhirMappingService: FhirMappingService,
      executionId: Option[String] = None
  ): Dataset[FhirMappingResult] = {
    import spark.implicits._
    val sources = fhirMappingService.sources
    df.flatMap(row => executeMappingOnInput(toMappingInput(row, sources), fhirMappingService, executionId))
  }

  /**
   * Convert a row of the source DataFrame of a mapping into the input the mapping expressions see.
   *
   * For a single-source mapping, the row is a row of that source. For a multi-source mapping, it is a row of the joined
   * DataFrame (see FhirMappingJobManager.handleJoin): the main source's row is in the struct column `__<main alias>`,
   * and the rows joined from each other source are in the array column `__<alias>`.
   *
   * @param row     Row of the source DataFrame of the mapping
   * @param sources Aliases of the mapping's sources, the main source first
   * @return
   */
  def toMappingInput(row: Row, sources: Seq[String]): MappingInput = {
    sources match {
      case Seq(_) =>
        MappingInput(
          mainSource = convertRowToJObject(row) // convert the row to JSON object
            .removeField(
              _._1 == SourceHandler.INPUT_VALIDITY_ERROR
            ) // Remove the extra field appended during validation
            .asInstanceOf[JObject],
          validationErrors = Option(row.getAs[String](SourceHandler.INPUT_VALIDITY_ERROR)).toSeq
        )
      // Multiple sources joined into one row
      case _ =>
        val otherSourceRows =
          sources.tail
            .map(s =>
              s -> Option(row.getList[Row](row.schema.fieldIndex(s"__$s")))
                .map(_.asScala.toList)
                .getOrElse(List.empty)
            )

        val mainSource = row.getStruct(row.schema.fieldIndex(s"__${sources.head}"))

        // Check if there is any validation error
        val validationErrors =
          Option(mainSource.getAs[String](SourceHandler.INPUT_VALIDITY_ERROR)).toSeq ++
            otherSourceRows.flatMap(rows =>
              rows._2.flatMap(r => Option(r.getAs[String](SourceHandler.INPUT_VALIDITY_ERROR)))
            )

        val jo =
          convertRowToJObject(mainSource) // convert the row to JSON object
            .removeField(f =>
              f._1.startsWith("__")
            ) // Remove the extra field appended during validation and other source objects
            .asInstanceOf[JObject]
        // Parse data coming from other sources as context parameters
        val otherObjectMap: Map[String, JValue] =
          otherSourceRows.flatMap { case (alias, rows) =>
            rows
              .map(r => convertRowToJObject(r).removeField(f => f._1.startsWith("__"))) match {
              case Nil => None
              case Seq(o) => Some(alias -> o)
              case oth => Some(alias -> JArray(oth))
            }
          }.toMap

        MappingInput(jo, otherObjectMap, validationErrors)
    }
  }

  /**
   * Execute the mapping on one input: map it with the mapping service, or report its validation errors if it has any.
   *
   * This is what a mapping job runs on each row of its source DataFrame, without Spark, so a caller holding inputs
   * built with [[toMappingInput]] gets exactly the results a mapping job would produce for them. It blocks the calling
   * thread until the input is mapped, for at most the configured mapping timeout.
   *
   * @param input              Input to be mapped
   * @param fhirMappingService Mapping service for a specific FhirMapping together with contextual data and mapping scripts
   * @param executionId        Id of FhirMappingJobExecution object
   * @return The mapping results for the input: one per mapped resource, or a single one carrying the error
   */
  def executeMappingOnInput(
      input: MappingInput,
      fhirMappingService: FhirMappingService,
      executionId: Option[String] = None
  ): Seq[FhirMappingResult] = {
    input.validationErrors match {
      // If input is valid
      case Nil => executeMappingOnValidInput(input, fhirMappingService, executionId)
      // If the input is not valid, return the error
      case validationErrors =>
        Seq(
          FhirMappingResult(
            jobId = fhirMappingService.jobId,
            mappingTaskName = fhirMappingService.mappingTaskName,
            timestamp = Timestamp.from(Instant.now()),
            source = fhirMappingService.sources match {
              case Seq(_) => Serialization.write(input.mainSource)
              case _ => input.serialized
            },
            error = Some(
              FhirMappingError(
                code = FhirMappingErrorCodes.INVALID_INPUT,
                description = validationErrors.mkString("\n")
              )
            ),
            executionId = executionId,
            projectId = fhirMappingService.projectId
          )
        )
    }
  }

  /**
   * Execute the mapping on a valid JSON converted input
   *
   * @param input              Input to be mapped, without validation errors
   * @param fhirMappingService Mapping service
   * @param executionId        Id of FhirMappingJobExecution object
   * @return
   */
  private def executeMappingOnValidInput(
      input: MappingInput,
      fhirMappingService: FhirMappingService,
      executionId: Option[String] = None
  ): Seq[FhirMappingResult] = {
    val jo = input.mainSource
    val otherInputs = input.otherSources
    // Serialized once for the row, however many results it produces
    val source = input.serialized

    val results =
      try {
        val mappedResources =
          Await.result(fhirMappingService.mapToFhir(jo, otherInputs), IgnifyrConfig.engineConfig.mappingTimeout)
        mappedResources.flatMap {
          // JSON Patch is a document that represents a series of operations to be applied to a target resource,
          // formatted as an array of objects. Each object describes a single operation, such as testing, adding,
          // removing, or replacing values at specific paths in the resource. Example format:
          //
          // [
          //   { "op": "test", "path": "/component/0/code/coding/0/code", "value": "80-6" },
          //   { "op": "remove", "path": "/component/0/code/coding/2" },
          //   { "op": "add", "path": "/component/0/code/coding/1", "value": { "system": "test", "code": "test" } },
          //   { "op": "replace", "path": "/component/0/code/coding/2/code", "value": "test3" }
          // ]
          //
          // If the input is recognized as a JSON Patch, return the patch document as a single result so it can be
          // passed directly to the body of a FHIR Patch interaction request.
          case (mappingExpr, resources, fhirInteraction)
              if fhirInteraction.exists(_.`type` == "patch") && resources.length > 1 =>
            Seq(
              FhirMappingResult(
                jobId = fhirMappingService.jobId,
                mappingTaskName = fhirMappingService.mappingTaskName,
                timestamp = Timestamp.from(Instant.now()),
                source = source,
                mappedFhirResource = Some(
                  MappedFhirResource(
                    mappedResource = Some(Serialization.write(JArray(resources.toList))),
                    fhirInteraction = fhirInteraction,
                    mappingExpr = Some(mappingExpr)
                  )
                ),
                executionId = executionId,
                projectId = fhirMappingService.projectId
              )
            )
          // Otherwise return each resource as a separate mapping result
          case (mappingExpr, resources, fhirInteraction) =>
            resources.map(r =>
              FhirMappingResult(
                jobId = fhirMappingService.jobId,
                mappingTaskName = fhirMappingService.mappingTaskName,
                timestamp = Timestamp.from(Instant.now()),
                source = source,
                mappedFhirResource = Some(
                  MappedFhirResource(
                    mappedResource = Some(Serialization.write(r)),
                    fhirInteraction = fhirInteraction,
                    mappingExpr = Some(mappingExpr)
                  )
                ),
                executionId = executionId,
                projectId = fhirMappingService.projectId,
                // Sink-routing discriminator (see FhirMappingResult.resourceType): whatever the mapped
                // output declares as its `resourceType` — a FHIR resource type or a non-FHIR target/table
                // name — deliberately optional and never validated here.
                resourceType = (r \ "resourceType").extractOpt[String]
              )
            )
        }
      } catch {
        // Exception in expression evaluation
        case FhirMappingException(mappingExpr, t: FhirExpressionException) =>
          var errorDescription = t.msg + t.t.map(_.getMessage).map(" " + _).getOrElse("")
          t.t.collect { case pathException: FhirPathException =>
            Option(pathException.getCause).collect {
              case clientException: FhirClientException =>
                clientException.serverResponse.foreach { serverResponse =>
                  errorDescription += s" Status Code: ${serverResponse.httpStatus}" +
                    serverResponse.responseBody.map(" Response Body: " + _).getOrElse("") +
                    serverResponse.outcomeIssues.map(" Outcome Issues: " + _)
                }
              case otherCause =>
                errorDescription += s" ${otherCause.getMessage}"
            }
          }
          Seq(
            FhirMappingResult(
              jobId = fhirMappingService.jobId,
              mappingTaskName = fhirMappingService.mappingTaskName,
              timestamp = Timestamp.from(Instant.now()),
              source = source,
              error = Some(
                FhirMappingError(
                  code = FhirMappingErrorCodes.MAPPING_ERROR,
                  description = errorDescription,
                  expression = t.expression
                )
              ),
              mappedFhirResource = Some(
                MappedFhirResource(
                  mappingExpr = Some(mappingExpr)
                )
              ),
              executionId = executionId,
              projectId = fhirMappingService.projectId
            )
          )
        // Other general exceptions
        case e: FhirMappingException =>
          Seq(
            FhirMappingResult(
              jobId = fhirMappingService.jobId,
              mappingTaskName = fhirMappingService.mappingTaskName,
              timestamp = Timestamp.from(Instant.now()),
              source = source,
              error = Some(
                FhirMappingError(
                  code = FhirMappingErrorCodes.MAPPING_ERROR,
                  description = ExceptionUtil.extractExceptionMessages(e)
                )
              ),
              executionId = executionId,
              projectId = fhirMappingService.projectId
            )
          )
        case e: TimeoutException =>
          logger.debug("Mapping timeout, continuing the processing of mappings...")
          Seq(
            FhirMappingResult(
              jobId = fhirMappingService.jobId,
              mappingTaskName = fhirMappingService.mappingTaskName,
              timestamp = Timestamp.from(Instant.now()),
              source = source,
              error = Some(
                FhirMappingError(
                  code = FhirMappingErrorCodes.MAPPING_TIMEOUT,
                  description =
                    s"A single row could not be mapped to FHIR in ${IgnifyrConfig.engineConfig.mappingTimeout.toString}!"
                )
              ),
              executionId = executionId,
              projectId = fhirMappingService.projectId
            )
          )
        case oth: Exception =>
          logger.error("Unexpected problem while executing the mappings...", oth)
          Seq(
            FhirMappingResult(
              jobId = fhirMappingService.jobId,
              mappingTaskName = fhirMappingService.mappingTaskName,
              timestamp = Timestamp.from(Instant.now()),
              source = source,
              error = Some(
                FhirMappingError(
                  code = FhirMappingErrorCodes.UNEXPECTED_PROBLEM,
                  description = "Exception:" + oth.getMessage
                )
              ),
              executionId = executionId,
              projectId = fhirMappingService.projectId
            )
          )
      }
    keepSourceOnce(results)
  }

  /**
   * Keeps the source of a row on the first of its results only, when it has several: all of them get the key of the row
   * (see [[FhirMappingResult.sourceKey]]) and the others an empty source. A row mapped to many resources (e.g. a C-CDA
   * document mapped to thousands of Observations) is then held, cached and shipped once rather than once per resource.
   *
   * @param results The results of one row, all carrying its source
   * @return The same results, the source kept on the first one only if there are several
   */
  private def keepSourceOnce(results: Seq[FhirMappingResult]): Seq[FhirMappingResult] =
    results match {
      case first +: others if others.nonEmpty =>
        val key = Some(sourceKeyOf(first.source))
        first.copy(sourceKey = key) +: others.map(_.copy(source = "", sourceKey = key))
      case _ => results
    }

  /**
   * The key of a source row: a hash of its serialization. It is derived from the content rather than counted, so that
   * it stays the same when Spark computes a partition of the results again (e.g. after losing a cached block), and two
   * results with the same key always have the same source.
   *
   * @param source The serialized row
   * @return The first 128 bits of the SHA-256 digest of the row, as 32 hexadecimal digits
   */
  private[engine] def sourceKeyOf(source: String): String =
    MessageDigest
      .getInstance("SHA-256")
      .digest(source.getBytes(StandardCharsets.UTF_8))
      .take(16)
      .map(b => f"$b%02x")
      .mkString
}
