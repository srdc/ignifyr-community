package io.ignifyr.format.cda

import io.ignifyr.connector.file.FileDataSourceReader
import io.ignifyr.connector.file.format.FileFormatRegistry
import io.ignifyr.connector.file.inline.{InlineSource, InlineSourceSettings}
import io.ignifyr.engine.data.read.SourceHandler
import io.ignifyr.engine.config.IgnifyrConfig
import io.ignifyr.engine.mapping.{FhirMappingService, MappingTaskExecutor}
import io.ignifyr.engine.model.{FhirMapping, FileSystemSource, FileSystemSourceSettings}
import io.ignifyr.engine.util.FhirMappingJobFormatter.formats
import io.onfhir.path.FhirPathEvaluator
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.json4s._
import org.json4s.jackson.JsonMethods
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Path, Paths}
import java.util.zip.{ZipEntry, ZipOutputStream}
import scala.concurrent.Await
import scala.concurrent.duration.DurationInt
import scala.util.Using

/**
 * The CDA format read through the engine's source handler and the file connector, on the HL7 example CCD (`cda/hl7/CCD2.xml`, see the
 * README there): a file, a folder and a zip archive of documents, and a document given within the job. The rows are
 * turned into the mapping input as a mapping job does ([[MappingTaskExecutor.toMappingInput]]) and queried with the
 * FHIRPath evaluator of a mapping service, so the expressions here behave as they do in a mapping.
 */
class CdaSourceFormatTest extends AnyFlatSpec with Matchers with BeforeAndAfterAll {

  private val spark: SparkSession = IgnifyrConfig.sparkSession
  private val reader = new FileDataSourceReader(spark)

  private val hl7Folder: Path = Paths.get(getClass.getResource("/cda/hl7").toURI)
  private val ccd: String = Files.readString(hl7Folder.resolve("CCD2.xml"))

  private val workFolder: Path = Files.createTempDirectory("cda-source-format-test")

  override def afterAll(): Unit = {
    Files.walk(workFolder).sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.deleteIfExists(p))
    super.afterAll()
  }

  private def settings(folder: Path) =
    FileSystemSourceSettings("cda-test", "https://example.org/cda", folder.toAbsolutePath.toString)

  private def binding(path: String, options: Map[String, String] = Map.empty) =
    FileSystemSource(path = path, contentType = CdaSourceFormat.ContentType, options = options)

  /** Reads a source as a mapping job does, through the engine's source handler */
  private def read(folder: Path, path: String): DataFrame =
    SourceHandler.readSource("cda", spark, binding(path), settings(folder), None)

  /** The documents of a frame as mapping jobs see them */
  private def documents(df: DataFrame): Seq[JObject] =
    df.collect().toSeq.map(row => MappingTaskExecutor.toMappingInput(row, Seq("cda")).mainSource)

  /** The FHIRPath evaluator a mapping evaluates its expressions with */
  private val fhirPath: FhirPathEvaluator =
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

  private lazy val document: JObject = documents(read(hl7Folder, "CCD2.xml")).head

  private def strings(expression: String, on: JObject = document): Seq[String] = fhirPath.evaluateString(expression, on)

  "The CDA format" should "be discovered by the file connector for the cda content type" in {
    FileFormatRegistry.sourceFormat(CdaSourceFormat.ContentType) shouldBe a[CdaSourceFormat]
  }

  it should "read a CDA document as one row" in {
    val df = read(hl7Folder, "CCD2.xml")
    df.count() shouldBe 1
    df.columns should contain allOf ("recordTarget", "component", "templateId", "title", "_file")
  }

  it should "give FHIRPath the header fields of the document" in {
    strings("title.xmlText") shouldBe Seq("Summary of Patient Chart")
    strings("id.root") shouldBe Seq("be84a8e4-a22e-4210-a4a6-b3c48273e84c")
    strings("templateId.where(root = '2.16.840.1.113883.10.20.22.1.2').extension") shouldBe Seq("2014-06-09")
    strings("effectiveTime._fhirDateTime") shouldBe Seq("2014-10-15T10:30:26-05:00")
    strings("recordTarget.patientRole.patient.name.given.xmlText") shouldBe Seq("Isabella")
    strings("recordTarget.patientRole.patient.name.family.xmlText") shouldBe Seq("Jones")
    strings("recordTarget.patientRole.patient.administrativeGenderCode.code") shouldBe Seq("F")
    strings("recordTarget.patientRole.patient.birthTime._fhirDateTime") shouldBe Seq("1950-12-19")
    strings("recordTarget.patientRole.patient.sdtcRaceCode.code") shouldBe Seq("2114-7")
    strings("_file").head should endWith("CCD2.xml")
  }

  it should "give FHIRPath the sections of the document" in {
    val sections = "component.structuredBody.component.section"
    strings(s"$sections.title.xmlText") shouldBe Seq(
      "ALLERGIES AND ADVERSE REACTIONS",
      "MEDICATIONS",
      "PROBLEMS",
      "PROCEDURES",
      "RESULTS",
      "SOCIAL HISTORY",
      "Vital Signs (Last Filed)"
    )
    strings(s"$sections.where(templateId.root = '2.16.840.1.113883.10.20.22.2.7.1').title.xmlText") shouldBe
      Seq("PROCEDURES")
    strings(s"$sections.where(templateId.root = '2.16.840.1.113883.10.20.22.2.6.1').text.xmlText") shouldBe
      Seq("No known allergies")
    strings(s"$sections.where(nullFlavor = 'NI').title.xmlText") shouldBe Seq("MEDICATIONS", "PROBLEMS")
  }

  it should "give FHIRPath the entries of the document" in {
    val sections = "component.structuredBody.component.section"
    fhirPath.evaluate(s"$sections.entry", document) should have size 7
    // the allergy concern act and the allergy - intolerance observation within it
    val allergy = s"$sections.entry.act.where(templateId.root = '2.16.840.1.113883.10.20.22.4.30')"
    strings(s"$allergy.statusCode.code") shouldBe Seq("active")
    strings(s"$allergy.effectiveTime.low._fhirDateTime") shouldBe Seq("2014-10-03T10:30:26-05:00")
    strings(
      s"$allergy.entryRelationship.observation.where(templateId.root = '2.16.840.1.113883.10.20.22.4.7').value.code"
    ) shouldBe
      Seq("419199007")
    // the entries of the procedures section: a procedure, an observation and an act
    val procedures = s"$sections.where(templateId.root = '2.16.840.1.113883.10.20.22.2.7.1').entry"
    strings(s"$procedures.select(procedure | observation | act).code.code") shouldBe
      Seq("6025007", "268400002", "61310001")
    val appendectomy = s"$procedures.procedure"
    strings(s"$appendectomy.code.xsiType") shouldBe Seq("CE")
    strings(s"$appendectomy.effectiveTime.xsiType") shouldBe Seq("IVL_TS")
    strings(s"$appendectomy.effectiveTime.low._fhirDateTime") shouldBe Seq("2014-10-02T10:30:26-05:00")
    strings(s"$appendectomy.effectiveTime.high._fhirDateTime") shouldBe Seq("2014-10-02T12:42:45-05:00")
    // its text points at its row of the narrative table, its code's original text at the row's description
    strings(s"$appendectomy.text.reference._text") shouldBe
      Seq("Laparoscopic appendectomy 03 Feb 2014 09:22am- 03 Feb 2014 11:15am Completed")
    strings(s"$appendectomy.code.originalText.reference._text") shouldBe Seq("Laparoscopic appendectomy")
  }

  it should "read the XML documents of a folder, not its other files or sub-folders" in {
    val folder = Files.createDirectories(workFolder.resolve("folder"))
    Files.writeString(folder.resolve("one.xml"), ccd)
    Files.writeString(folder.resolve("two.XML"), ccd.replace("Isabella", "Mia"))
    Files.writeString(folder.resolve("notes.txt"), "not a document")
    Files.writeString(Files.createDirectories(folder.resolve("nested")).resolve("three.xml"), ccd)

    val docs = documents(read(workFolder, "folder"))
    docs.flatMap(strings("recordTarget.patientRole.patient.name.given.xmlText", _)) should contain theSameElementsAs
      Seq("Isabella", "Mia")
  }

  it should "read the XML entries of a zip archive" in {
    val zip = workFolder.resolve("documents.zip")
    Using.resource(new ZipOutputStream(Files.newOutputStream(zip))) { out =>
      def entry(name: String, content: String): Unit = {
        out.putNextEntry(new ZipEntry(name))
        if (content != null) out.write(content.getBytes("UTF-8"))
        out.closeEntry()
      }
      entry("ccd/", null)
      entry("ccd/one.xml", ccd)
      entry("ccd/two.xml", ccd.replace("Isabella", "Mia"))
      entry("ccd/readme.txt", "not a document")
      entry("__MACOSX/ccd/._one.xml", "resource fork")
    }

    val docs = documents(read(workFolder, "documents.zip"))
    docs.flatMap(strings("recordTarget.patientRole.patient.name.given.xmlText", _)) should contain theSameElementsAs
      Seq("Isabella", "Mia")
    docs.flatMap(strings("_file", _)).map(f => f.substring(f.indexOf("!/"))) should contain theSameElementsAs
      Seq("!/ccd/one.xml", "!/ccd/two.xml")
  }

  it should "read a document given within the mapping job" in {
    val inline = SourceHandler.readSource(
      "cda",
      spark,
      InlineSource(contentType = CdaSourceFormat.ContentType, content = ccd),
      InlineSourceSettings("inline", "https://example.org/cda"),
      None
    )
    strings("title.xmlText", documents(inline).head) shouldBe Seq("Summary of Patient Chart")
  }

  it should "read elements with both an ID attribute and an id element" in {
    val doc = """<ClinicalDocument xmlns="urn:hl7-org:v3"><id root="d1"/><component><structuredBody><component>
                |<section ID="s1"><id root="s-id"/><title>T</title></section>
                |</component></structuredBody></component></ClinicalDocument>""".stripMargin
    Files.writeString(workFolder.resolve("ids.xml"), doc)
    val section = "component.structuredBody.component.section"
    val read1 = documents(read(workFolder, "ids.xml")).head
    strings(s"$section.ID", read1) shouldBe Seq("s1")
    strings(s"$section.id.root", read1) shouldBe Seq("s-id")
  }

  it should "map one document to a resource per entry" in {
    val mapping = JsonMethods
      .parse(
        """{
          |  "id": "ccd-procedures", "url": "https://example.org/ccd-procedures", "name": "ccd-procedures",
          |  "source": [{"alias": "cda", "url": "http://hl7.org/cda/stds/core/StructureDefinition/ClinicalDocument"}],
          |  "mapping": [{"expression": {"name": "procedures", "language": "application/fhir-template+json", "value": {
          |    "{{#p}}": "{{component.structuredBody.component.section.where(templateId.root = '2.16.840.1.113883.10.20.22.2.7.1').entry.select(procedure | observation | act)}}",
          |    "{{*}}": {
          |      "resourceType": "Procedure",
          |      "status": "completed",
          |      "code": {"coding": [{"code": "{{%p.code.code}}", "display": "{{%p.code.displayName}}"}],
          |               "text": "{{? %p.code.originalText.reference._text}}"},
          |      "occurrencePeriod": {"start": "{{? %p.effectiveTime.low._fhirDateTime}}", "end": "{{? %p.effectiveTime.high._fhirDateTime}}"}
          |    }
          |  }}}]
          |}""".stripMargin
      )
      .extract[FhirMapping]
    val service = new FhirMappingService(
      "job",
      "task",
      Seq("cda"),
      Map.empty,
      mapping.mapping,
      mapping.variable,
      None,
      None,
      Map.empty,
      None
    )
    val resources = Await.result(service.mapToFhir(document), 30.seconds).flatMap(_._2)
    resources should have size 3
    resources.flatMap(r => (r \ "code" \ "coding").children.map(_ \ "code")) shouldBe
      Seq(JString("6025007"), JString("268400002"), JString("61310001"))
    resources.head \ "code" \ "text" shouldBe JString("Laparoscopic appendectomy")
    resources.head \ "occurrencePeriod" \ "end" shouldBe JString("2014-10-02T12:42:45-05:00")
  }

  it should "refuse to read a stream" in {
    an[UnsupportedOperationException] should be thrownBy reader.read(
      binding("."),
      settings(hl7Folder).copy(asStream = true),
      None
    )
  }

  it should "refuse a time zone it does not know" in {
    the[IllegalArgumentException] thrownBy reader.read(
      binding("CCD2.xml", Map("timeZone" -> "Mars/Olympus")),
      settings(hl7Folder),
      None
    ) should have message "The 'timeZone' option of a cda source is not a time zone: Mars/Olympus"
  }
}
