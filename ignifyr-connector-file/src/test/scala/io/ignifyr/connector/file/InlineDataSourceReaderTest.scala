package io.ignifyr.connector.file

import io.ignifyr.connector.file.format.MissingFileFormatException
import io.ignifyr.connector.file.format.source.CsvSourceFormat
import io.ignifyr.connector.file.inline.{InlineDataSourceReader, InlineSource, InlineSourceSettings}
import io.ignifyr.engine.config.IgnifyrConfig
import io.ignifyr.engine.data.read.SourceHandler
import io.ignifyr.engine.model.{FhirMappingTask, MappingJobSourceSettings, SourceContentTypes}
import io.ignifyr.engine.spi.ExtensionRegistry
import io.ignifyr.engine.util.FhirMappingJobFormatter.formats
import org.apache.spark.sql.types._
import org.apache.spark.sql.{Row, SparkSession}
import org.json4s.jackson.Serialization
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.sql.Date

/**
 * Reading the data given within a mapping job ([[InlineSource]]): it reads as the same content would from a file,
 * typed by the schema of the mapping source, and only in the formats that can read it.
 */
class InlineDataSourceReaderTest extends AnyFlatSpec with Matchers {

  val sparkSession: SparkSession = IgnifyrConfig.sparkSession

  val reader = new InlineDataSourceReader(sparkSession)

  val settings: InlineSourceSettings = InlineSourceSettings(name = "pasted", sourceUri = "https://example.org/pasted")

  /** The schema of the mapping source: a required id, an integer and a date */
  val patientSchema: StructType = StructType(
    Seq(
      StructField("pid", StringType, nullable = false),
      StructField("age", IntegerType),
      StructField("birthDate", DateType),
      StructField("note", StringType)
    )
  )

  "The file connector extension" should "register the inline source connector and its job models" in {
    val connector = ExtensionRegistry.sourceConnectors.get(classOf[InlineSource])
    connector.map(_.id) shouldBe Some("inline")
    connector.map(_.settingsClass) shouldBe Some(classOf[InlineSourceSettings])
    ExtensionRegistry.jobModelClasses.values.toSeq should contain allOf (
      classOf[InlineSource],
      classOf[InlineSourceSettings]
    )
  }

  it should "list the formats reading inline data, which are not the binary ones" in {
    val inlineLine = new FileConnectorExtension().extraCapabilities.find(_.startsWith("inline source formats")).get
    inlineLine should (include(SourceContentTypes.CSV) and include(SourceContentTypes.TSV))
    inlineLine should not include SourceContentTypes.PARQUET
  }

  "A mapping task with inline data" should "parse from and serialize to job JSON" in {
    val json =
      """{
        |  "name": "patient-mapping",
        |  "mappingRef": "https://example.org/mappings/patient",
        |  "sourceBinding": {
        |    "patient": {"jsonClass": "InlineSource", "contentType": "csv", "content": "pid,age\np1,30"}
        |  }
        |}""".stripMargin
    val task = Serialization.read[FhirMappingTask](json)
    task.sourceBinding("patient") shouldBe InlineSource(contentType = "csv", content = "pid,age\np1,30")
    Serialization.read[FhirMappingTask](Serialization.write(task)) shouldBe task

    val sourceSettings = Serialization.read[Map[String, MappingJobSourceSettings]](
      """{"patient": {"jsonClass": "InlineSourceSettings", "name": "pasted", "sourceUri": "https://example.org/pasted"}}"""
    )
    sourceSettings shouldBe Map("patient" -> settings)
  }

  "The inline data source reader" should "type CSV content with the schema of the mapping source" in {
    val content =
      "pid,age,birthDate,note\r\n" +
        "p1,30,1994-05-17,plain\r\n" +
        "\r\n" + // a blank line is dropped, as from a file
        "p2,,2001-11-02,\"two\nlines, and a comma\"\n" +
        // Spark's default escape character is a backslash, as for a file
        "p3,41,1983-01-30,\"a \\\"quoted\\\" word\""
    val df = reader.read(InlineSource(SourceContentTypes.CSV, content), settings, Some(patientSchema))

    df.schema.map(f => f.name -> f.dataType) shouldBe patientSchema.map(f => f.name -> f.dataType)
    df.collect().toSeq shouldBe Seq(
      Row("p1", 30, Date.valueOf("1994-05-17"), "plain"),
      Row("p2", null, Date.valueOf("2001-11-02"), "two\nlines, and a comma"),
      Row("p3", 41, Date.valueOf("1983-01-30"), "a \"quoted\" word")
    )
  }

  it should "infer the types of CSV content without a schema, as for a file" in {
    val df = reader.read(InlineSource(SourceContentTypes.CSV, "pid,age\np1,30\np2,41"), settings, None)
    df.schema.map(f => f.name -> f.dataType) shouldBe Seq("pid" -> StringType, "age" -> IntegerType)
    df.collect().toSeq shouldBe Seq(Row("p1", 30), Row("p2", 41))
  }

  it should "read TSV content with a tab separator unless the options give another one" in {
    val tsv = reader.read(InlineSource(SourceContentTypes.TSV, "pid\tage\np1\t30"), settings, None)
    tsv.collect().toSeq shouldBe Seq(Row("p1", 30))

    val semicolons =
      reader.read(InlineSource(SourceContentTypes.CSV, "pid;age\np1;30", Map("sep" -> ";")), settings, None)
    semicolons.collect().toSeq shouldBe Seq(Row("p1", 30))
  }

  it should "apply the distinct option" in {
    val content = "pid,age\np1,30\np1,30\np2,41"
    reader.read(InlineSource(SourceContentTypes.CSV, content), settings, None).count() shouldBe 3
    reader
      .read(InlineSource(SourceContentTypes.CSV, content, Map("distinct" -> "true")), settings, None)
      .count() shouldBe 2
  }

  it should "mark the rows missing a required column as invalid, as for a file" in {
    val df = SourceHandler.readSource(
      "patient",
      sparkSession,
      InlineSource(SourceContentTypes.CSV, "pid,age,birthDate,note\np1,30,,\n,41,,"),
      settings,
      Some(patientSchema)
    )
    df.select(SourceHandler.INPUT_VALIDITY_ERROR).collect().map(_.getString(0)).toSeq shouldBe Seq(
      null,
      "The following required columns are missing or null: pid"
    )
  }

  it should "apply the preprocessing SQL of the source" in {
    val df = SourceHandler.readSource(
      "patient",
      sparkSession,
      InlineSource(
        SourceContentTypes.CSV,
        "pid,age\np1,30\np2,41",
        preprocessSql = Some("SELECT * FROM patient WHERE age > 35")
      ),
      settings,
      None
    )
    df.select("pid").collect().map(_.getString(0)).toSeq shouldBe Seq("p2")
  }

  it should "refuse inline data of a binary format" in {
    val error = intercept[IllegalArgumentException] {
      reader.read(InlineSource(SourceContentTypes.PARQUET, "PAR1"), settings, None)
    }
    error.getMessage should include("'parquet' cannot be given inline")
  }

  it should "name the module to install for a format that is not installed" in {
    // the JSON source format is the enterprise ignifyr-format-json, not on this classpath
    val error = intercept[MissingFileFormatException] {
      reader.read(InlineSource(SourceContentTypes.JSON, """[{"pid": "p1"}]"""), settings, None)
    }
    error.getMessage should include("ignifyr-format-json")
  }

  "Splitting CSV content into records" should "split at the line breaks outside of quoted values" in {
    CsvSourceFormat.splitRecords("a,b\r\n1,\"x\r\ny\"\n\n2,\"say \"\"hi\"\"\"\r\n", '"', '\\') shouldBe Seq(
      "a,b",
      "1,\"x\r\ny\"",
      "2,\"say \"\"hi\"\"\""
    )
  }

  it should "keep an escaped quote within a quoted value" in {
    CsvSourceFormat.splitRecords("1,\"a \\\" b\nc\"\n2,d", '"', '\\') shouldBe Seq("1,\"a \\\" b\nc\"", "2,d")
  }

  it should "use the given quote character" in {
    CsvSourceFormat.splitRecords("1,'x\ny'\n2,z", '\'', '\\') shouldBe Seq("1,'x\ny'", "2,z")
  }
}
