package io.ignifyr.test.engine.mapping

import io.ignifyr.engine.config.IgnifyrConfig
import io.ignifyr.engine.data.read.SourceHandler.INPUT_VALIDITY_ERROR
import io.ignifyr.engine.mapping.context.IMappingContextLoader
import io.ignifyr.engine.mapping.job.FhirMappingJobManager
import io.ignifyr.engine.mapping.schema.IFhirSchemaLoader
import io.ignifyr.engine.mapping.{FhirMappingService, MappingInput, MappingTaskExecutor}
import io.ignifyr.engine.model._
import io.ignifyr.engine.repository.mapping.IFhirMappingRepository
import io.ignifyr.engine.util.FhirMappingJobFormatter.formats
import org.apache.spark.sql.catalyst.expressions.GenericRowWithSchema
import org.apache.spark.sql.types.{ArrayType, StringType, StructField, StructType}
import org.apache.spark.sql.{Row, SparkSession}
import org.json4s.JsonAST.{JArray, JObject, JString, JValue}
import org.json4s.jackson.JsonMethods
import org.mockito.MockitoSugar.mock
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.collection.mutable
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration.DurationInt
import scala.concurrent.{Await, Future}
import scala.jdk.CollectionConverters.SeqHasAsJava

/**
 * A mapping job maps each row of its source DataFrame in two steps: [[MappingTaskExecutor.toMappingInput]] turns the
 * row into what the mapping expressions see, and [[MappingTaskExecutor.executeMappingOnInput]] maps it. Callers that
 * map inputs without Spark (the server's live preview of an edited mapping) rely on these two steps, together with
 * [[FhirMappingJobManager.createMappingService]], producing exactly what a mapping job produces. This suite pins both
 * steps and that equivalence.
 */
class MappingTaskExecutorTest extends AnyFlatSpec with Matchers {

  private lazy val spark: SparkSession = IgnifyrConfig.sparkSession

  /**
   * A mapping of `patient` (and, when multi-source, the joined `observation`s) to a Patient resource, and to a resource
   * more for each of `moreValues`.
   */
  private def mapping(
      multiSource: Boolean = false,
      value: String = """{"resourceType": "Patient", "id": "{{pid}}"}""",
      moreValues: Seq[String] = Nil
  ): FhirMapping = {
    val expressions = (value +: moreValues).zipWithIndex
      .map { case (v, i) =>
        val name = if (i == 0) "patient" else s"resource$i"
        s"""{"expression": {"name": "$name", "language": "application/fhir-template+json", "value": $v}}"""
      }
      .mkString(", ")
    val sources =
      if (multiSource)
        """[{"alias": "patient", "url": "http://p", "joinOn": ["pid"]}, {"alias": "observation", "url": "http://o", "joinOn": ["pid"]}]"""
      else """[{"alias": "patient", "url": "http://p"}]"""
    JsonMethods
      .parse(s"""{
         |  "id": "patient-mapping", "url": "http://patient-mapping", "name": "patient-mapping",
         |  "source": $sources,
         |  "mapping": [$expressions]
         |}""".stripMargin)
      .extract[FhirMapping]
  }

  private def mappingService(fhirMapping: FhirMapping): FhirMappingService =
    new FhirMappingService(
      "job-1",
      "task-1",
      fhirMapping.source.map(_.alias),
      Map.empty,
      fhirMapping.mapping,
      fhirMapping.variable,
      None,
      None,
      Map.empty,
      Some("project-1")
    )

  private val patientSchema = StructType(
    Seq(
      StructField("pid", StringType),
      StructField("gender", StringType),
      StructField(INPUT_VALIDITY_ERROR, StringType)
    )
  )
  private val observationSchema = StructType(
    Seq(StructField("code", StringType), StructField(INPUT_VALIDITY_ERROR, StringType))
  )

  /** The joined DataFrame of a multi-source mapping: the main source's row as a struct, the others' as arrays */
  private val joinedSchema = StructType(
    Seq(
      StructField("__patient", patientSchema),
      StructField("__observation", ArrayType(observationSchema))
    )
  )

  private def patient(pid: String, gender: String, error: String = null): Row =
    new GenericRowWithSchema(Array(pid, gender, error), patientSchema)

  private def observation(code: String, error: String = null): Row =
    new GenericRowWithSchema(Array(code, error), observationSchema)

  private def joined(main: Row, observations: Row*): Row =
    new GenericRowWithSchema(Array(main, observations), joinedSchema)

  private def resourceOf(result: FhirMappingResult): JValue =
    JsonMethods.parse(result.mappedFhirResource.get.mappedResource.get)

  "toMappingInput" should "take a single-source row as the main source without the engine's validation field" in {
    MappingTaskExecutor.toMappingInput(patient("p1", "F"), Seq("patient")) shouldBe
      MappingInput(JObject("pid" -> JString("p1"), "gender" -> JString("F")))
  }

  it should "report the validation error of a single-source row" in {
    MappingTaskExecutor
      .toMappingInput(patient("p1", "F", "pid is invalid"), Seq("patient"))
      .validationErrors shouldBe Seq("pid is invalid")
  }

  it should "give the other sources of a joined row by alias: absent, an object or an array" in {
    val sources = Seq("patient", "observation")

    val none = MappingTaskExecutor.toMappingInput(joined(patient("p1", "F")), sources)
    none.mainSource shouldBe JObject("pid" -> JString("p1"), "gender" -> JString("F"))
    none.otherSources shouldBe empty

    MappingTaskExecutor
      .toMappingInput(joined(patient("p1", "F"), observation("c1")), sources)
      .otherSources shouldBe Map("observation" -> JObject("code" -> JString("c1")))

    MappingTaskExecutor
      .toMappingInput(joined(patient("p1", "F"), observation("c1"), observation("c2")), sources)
      .otherSources shouldBe Map(
      "observation" -> JArray(List(JObject("code" -> JString("c1")), JObject("code" -> JString("c2"))))
    )
  }

  it should "collect the validation errors of the main and the joined rows" in {
    MappingTaskExecutor
      .toMappingInput(
        joined(patient("p1", "F", "main is invalid"), observation("c1"), observation("c2", "c2 is invalid")),
        Seq("patient", "observation")
      )
      .validationErrors shouldBe Seq("main is invalid", "c2 is invalid")
  }

  "executeMappingOnInput" should "map a valid input" in {
    val results = MappingTaskExecutor.executeMappingOnInput(
      MappingInput(JObject("pid" -> JString("p1"))),
      mappingService(mapping()),
      Some("execution-1")
    )
    results should have size 1
    val result = results.head
    result.error shouldBe None
    resourceOf(result) \ "id" shouldBe JString("p1")
    result.mappedFhirResource.get.mappingExpr shouldBe Some("patient")
    result.resourceType shouldBe Some("Patient")
    result.source shouldBe """{"mainSource":{"pid":"p1"}}"""
    result.sourceKey shouldBe None
    (result.jobId, result.mappingTaskName, result.executionId, result.projectId) shouldBe
      ("job-1", "task-1", Some("execution-1"), Some("project-1"))
  }

  it should "give the other sources to the mapping expressions as context variables" in {
    val results = MappingTaskExecutor.executeMappingOnInput(
      MappingInput(JObject("pid" -> JString("p1")), Map("observation" -> JObject("code" -> JString("c1")))),
      mappingService(
        mapping(multiSource = true, value = """{"resourceType": "Patient", "id": "{{pid}}-{{%observation.code}}"}""")
      )
    )
    resourceOf(results.head) \ "id" shouldBe JString("p1-c1")
  }

  it should "report an invalid input of a single-source mapping without mapping it" in {
    val results = MappingTaskExecutor.executeMappingOnInput(
      MappingInput(JObject("pid" -> JString("p1")), validationErrors = Seq("pid is invalid")),
      mappingService(mapping())
    )
    results should have size 1
    results.head.error shouldBe Some(FhirMappingError(FhirMappingErrorCodes.INVALID_INPUT, "pid is invalid"))
    results.head.mappedFhirResource shouldBe None
    results.head.source shouldBe """{"pid":"p1"}"""
  }

  it should "report an invalid input of a multi-source mapping with all its sources and errors" in {
    val results = MappingTaskExecutor.executeMappingOnInput(
      MappingInput(
        JObject("pid" -> JString("p1")),
        Map("observation" -> JObject("code" -> JString("c1"))),
        Seq("main is invalid", "c1 is invalid")
      ),
      mappingService(mapping(multiSource = true))
    )
    results.head.error shouldBe Some(
      FhirMappingError(FhirMappingErrorCodes.INVALID_INPUT, "main is invalid\nc1 is invalid")
    )
    results.head.source shouldBe """{"mainSource":{"pid":"p1"},"observation":{"code":"c1"}}"""
  }

  it should "report a failing mapping expression as a mapping error" in {
    val results = MappingTaskExecutor.executeMappingOnInput(
      MappingInput(JObject("pid" -> JString("p1"))),
      mappingService(mapping(value = """{"resourceType": "Patient", "id": "{{pid.noSuchFunction()}}"}"""))
    )
    results should have size 1
    results.head.error.map(_.code) shouldBe Some(FhirMappingErrorCodes.MAPPING_ERROR)
    results.head.mappedFhirResource.flatMap(_.mappedResource) shouldBe None
  }

  /** A mapping of `patient` to a Patient and two Observations */
  private val threeResourceMapping = mapping(moreValues =
    Seq(
      """{"resourceType": "Observation", "id": "{{pid}}-1", "status": "final"}""",
      """{"resourceType": "Observation", "id": "{{pid}}-2", "status": "final"}"""
    )
  )

  it should "keep the source of an input mapped to several resources on the first of its results only" in {
    val results = MappingTaskExecutor.executeMappingOnInput(
      MappingInput(JObject("pid" -> JString("p1"))),
      mappingService(threeResourceMapping)
    )
    results.map(resourceOf(_) \ "id") shouldBe Seq(JString("p1"), JString("p1-1"), JString("p1-2"))
    results.map(_.source) shouldBe Seq("""{"mainSource":{"pid":"p1"}}""", "", "")
    results.map(_.hasSource) shouldBe Seq(true, false, false)
    results.flatMap(_.sourceKey).distinct should have size 1
    results.head.sourceKey.get should fullyMatch regex "[0-9a-f]{32}"
  }

  it should "derive the key of an input from its content" in {
    def keyOf(pid: String): Option[String] =
      MappingTaskExecutor
        .executeMappingOnInput(MappingInput(JObject("pid" -> JString(pid))), mappingService(threeResourceMapping))
        .head
        .sourceKey
    keyOf("p1") shouldBe keyOf("p1")
    keyOf("p1") should not be keyOf("p2")
  }

  it should "keep the source on the single result of a failing input mapped to several resources" in {
    val results = MappingTaskExecutor.executeMappingOnInput(
      MappingInput(JObject("pid" -> JString("p1"))),
      mappingService(
        mapping(moreValues = Seq("""{"resourceType": "Observation", "id": "{{pid.noSuchFunction()}}"}"""))
      )
    )
    results should have size 1
    results.head.error.map(_.code) shouldBe Some(FhirMappingErrorCodes.MAPPING_ERROR)
    results.head.source shouldBe """{"mainSource":{"pid":"p1"}}"""
    results.head.sourceKey shouldBe None
  }

  "FhirMappingResultConverter" should "group the results of a row by its key, with the source its first result carries" in {
    val inputs = Seq("p1", "p2").map(pid => MappingInput(JObject("pid" -> JString(pid))))
    val service = mappingService(threeResourceMapping)
    val results = inputs.flatMap(MappingTaskExecutor.executeMappingOnInput(_, service))
    // the row's results in another order than the mapping produced them
    val grouped = results.reverse
      .groupBy(FhirMappingResultConverter.rowKeyOf)
      .values
      .map(rowResults => FhirMappingResultConverter.convertRowResultsToFhirMappingResultsForInput(rowResults.iterator))
      .toSeq
      .sortBy(_.source)
    grouped.map(_.source) shouldBe inputs.map(_.serialized)
    grouped.map(_.mappedFhirResources.size) shouldBe Seq(3, 3)
  }

  /** The results without their timestamps, which differ between two runs */
  private def comparable(results: Seq[FhirMappingResult]): Seq[FhirMappingResult] =
    results
      .map(_.copy(timestamp = null))
      .sortBy(result => (result.sourceKey, result.source, result.mappedFhirResource.flatMap(_.mappedResource)))

  "executeMapping" should "produce what executeMappingOnInput produces for each input of a single-source DataFrame" in {
    val rows = Seq(patient("p1", "F"), patient("p2", "M", "p2 is invalid"), patient("p3", null))
    val service = mappingService(mapping())
    val df = spark.createDataFrame(rows.asJava, patientSchema)

    val viaSpark = MappingTaskExecutor.executeMapping(spark, df, service, Some("execution-1")).collect().toSeq
    val perInput = df
      .collect()
      .toSeq
      .flatMap(row =>
        MappingTaskExecutor
          .executeMappingOnInput(MappingTaskExecutor.toMappingInput(row, service.sources), service, Some("execution-1"))
      )

    viaSpark should have size 3
    comparable(viaSpark) shouldBe comparable(perInput)
  }

  it should "produce what executeMappingOnInput produces for each input of a joined DataFrame" in {
    val rows = Seq(
      joined(patient("p1", "F"), observation("c1")),
      joined(patient("p2", "M"), observation("c2"), observation("c3", "c3 is invalid")),
      joined(patient("p3", "F"))
    )
    val service = mappingService(
      mapping(multiSource = true, value = """{"resourceType": "Patient", "id": "{{pid}}", "gender": "{{gender}}"}""")
    )
    val df = spark.createDataFrame(rows.asJava, joinedSchema)

    val viaSpark = MappingTaskExecutor.executeMapping(spark, df, service).collect().toSeq
    val perInput = df
      .collect()
      .toSeq
      .flatMap(row =>
        MappingTaskExecutor.executeMappingOnInput(MappingTaskExecutor.toMappingInput(row, service.sources), service)
      )

    viaSpark should have size 3
    comparable(viaSpark) shouldBe comparable(perInput)
  }

  it should "produce what executeMappingOnInput produces for inputs mapped to several resources" in {
    val rows = Seq(patient("p1", "F"), patient("p2", "M"), patient("p3", "F", "p3 is invalid"))
    val service = mappingService(threeResourceMapping)
    val df = spark.createDataFrame(rows.asJava, patientSchema)

    val viaSpark = MappingTaskExecutor.executeMapping(spark, df, service).collect().toSeq
    val perInput = df
      .collect()
      .toSeq
      .flatMap(row =>
        MappingTaskExecutor.executeMappingOnInput(MappingTaskExecutor.toMappingInput(row, service.sources), service)
      )

    viaSpark should have size 7
    viaSpark.count(_.hasSource) shouldBe 3
    comparable(viaSpark) shouldBe comparable(perInput)
  }

  /** A context loader answering every definition with the given context, remembering what was asked */
  private class StubContextLoader(context: FhirMappingContext) extends IMappingContextLoader {
    val requested: mutable.Buffer[FhirMappingContextDefinition] = mutable.Buffer.empty

    override def retrieveContext(contextDefinition: FhirMappingContextDefinition): Future[FhirMappingContext] = {
      requested += contextDefinition
      Future.successful(context)
    }
  }

  private val genderMap = ConceptMapContext(Map("F" -> Seq(Map("target_code" -> "female"))))

  /** A mapping using a concept map context and the main source's configuration context */
  private def mappingWithContexts: FhirMapping =
    mapping(value =
      """{"resourceType": "Patient", "id": "{{pid}}", "gender": "{{mpp:getConcept(%genderMap, gender).target_code}}", "meta": {"source": "{{%sourceSystem.sourceUri}}"}}"""
    ).copy(context = Map("genderMap" -> FhirMappingContextDefinition("concept-map", Some("gender-map.csv"), None)))

  private def jobManager(contextLoader: IMappingContextLoader): FhirMappingJobManager =
    new FhirMappingJobManager(mock[IFhirMappingRepository], contextLoader, mock[IFhirSchemaLoader], Map.empty, spark)

  "createMappingService" should "build a mapping service with the mapping's contexts and the main source's settings" in {
    val contextLoader = new StubContextLoader(genderMap)
    val service = Await.result(
      jobManager(contextLoader).createMappingService(
        "job-1",
        "task-1",
        mappingWithContexts,
        FileSystemSourceSettings("source", "http://source-system", "data"),
        projectId = Some("project-1")
      ),
      30.seconds
    )

    contextLoader.requested.map(_.url) shouldBe Seq(Some("gender-map.csv"))
    service.sources shouldBe Seq("patient")
    service.projectId shouldBe Some("project-1")
    val result = MappingTaskExecutor
      .executeMappingOnInput(MappingInput(JObject("pid" -> JString("p1"), "gender" -> JString("F"))), service)
      .head
    result.error shouldBe None
    resourceOf(result) \ "gender" shouldBe JString("female")
    resourceOf(result) \ "meta" \ "source" shouldBe JString("http://source-system")
  }

  it should "load the contexts with the given context loader instead of its own" in {
    val ownLoader = new StubContextLoader(ConceptMapContext(Map.empty))
    val givenLoader = new StubContextLoader(genderMap)
    Await.result(
      jobManager(ownLoader).createMappingService(
        "job-1",
        "task-1",
        mappingWithContexts,
        FileSystemSourceSettings("source", "http://source-system", "data"),
        mappingContextLoader = givenLoader
      ),
      30.seconds
    )

    givenLoader.requested should have size 1
    ownLoader.requested shouldBe empty
  }
}
