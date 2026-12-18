package io.ignifyr.format.cda

import io.ignifyr.engine.config.IgnifyrConfig
import io.ignifyr.engine.data.read.SourceHandler
import io.ignifyr.engine.mapping.{FhirMappingService, MappingTaskExecutor}
import io.ignifyr.engine.model.{FileSystemSource, FileSystemSourceSettings}
import io.onfhir.path.FhirPathEvaluator
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.json4s.JsonAST.JObject

import java.nio.file.{Path, Paths}

/**
 * Reading CDA documents as a mapping job does, and querying them as a mapping does: through the engine's source
 * handler and the file connector, then [[MappingTaskExecutor.toMappingInput]], then the FHIRPath evaluator of a mapping
 * service. The HL7 example documents are in `cda/hl7` (see the README there).
 */
trait CdaTestSupport {

  protected val spark: SparkSession = IgnifyrConfig.sparkSession

  protected val hl7Folder: Path = Paths.get(getClass.getResource("/cda/hl7").toURI)

  protected def settings(folder: Path): FileSystemSourceSettings =
    FileSystemSourceSettings("cda-test", "https://example.org/cda", folder.toAbsolutePath.toString)

  protected def binding(path: String, options: Map[String, String] = Map.empty): FileSystemSource =
    FileSystemSource(path = path, contentType = CdaSourceFormat.ContentType, options = options)

  /** Reads a source as a mapping job does, through the engine's source handler */
  protected def read(folder: Path, path: String, options: Map[String, String] = Map.empty): DataFrame =
    SourceHandler.readSource("cda", spark, binding(path, options), settings(folder), None)

  /** The documents of a frame as mapping jobs see them */
  protected def documents(df: DataFrame): Seq[JObject] =
    df.collect().toSeq.map(row => MappingTaskExecutor.toMappingInput(row, Seq("cda")).mainSource)

  /** One HL7 example document as a mapping sees it */
  protected def hl7Document(file: String, options: Map[String, String] = Map.empty): JObject =
    documents(read(hl7Folder, file, options)).head

  /** The FHIRPath evaluator a mapping evaluates its expressions with */
  protected val fhirPath: FhirPathEvaluator =
    new FhirMappingService(
      "job",
      "task",
      Seq("cda"),
      Map.empty,
      Seq.empty,
      Seq.empty,
      None,
      None,
      Map.empty,
      None
    ).templateEngine.fhirPathEvaluator
}
