package io.ignifyr.test.engine.mapping

import io.ignifyr.engine.mapping.schema.SchemaConverter
import io.ignifyr.engine.util.MajorFhirVersion
import org.apache.spark.sql.types._
import org.json4s.JObject
import org.json4s.jackson.JsonMethods
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/**
 * Pins `fieldsToSchema`, the Spark-column -> FHIR-element table behind schema inference and schema
 * export. It is a plain lookup table with no dependencies, so a silently changed entry produces a
 * wrong element type in an exported StructureDefinition rather than an error.
 *
 * The opposite direction (`convertSchema`) is pinned at the end for a self-contained logical schema,
 * under both the R4 and the R5 parser. Schema handling around it that needs onFHIR's base FHIR config
 * (the server's `SchemaFolderRepository.initBaseFhirConfig`) is covered where that context exists — the
 * server's long-tier `SchemaEndpointTest`. The round-trip test below quotes the read direction's
 * values to keep the two directions' known asymmetries visible.
 */
class SchemaConverterTest extends AnyFlatSpec with Matchers {

  private val schemaConverter = new SchemaConverter(MajorFhirVersion.R4)

  private def fhirTypeOf(sparkType: DataType, nullable: Boolean = true): Option[String] =
    schemaConverter
      .fieldsToSchema(StructField("col", sparkType, nullable), "Schema")
      .dataTypes
      .flatMap(_.headOption.map(_.dataType))

  "fieldsToSchema" should "map the Spark integral types onto FHIR integer types" in {
    fhirTypeOf(IntegerType) shouldBe Some("integer")
    fhirTypeOf(ShortType) shouldBe Some("integer")
    fhirTypeOf(ByteType) shouldBe Some("integer")
    fhirTypeOf(LongType) shouldBe Some("integer64")
  }

  it should "map the Spark fractional types onto FHIR decimal" in {
    fhirTypeOf(DoubleType) shouldBe Some("decimal")
    fhirTypeOf(FloatType) shouldBe Some("decimal")
    fhirTypeOf(DataTypes.createDecimalType(10, 2)) shouldBe Some("decimal")
  }

  it should "map the remaining supported Spark types" in {
    fhirTypeOf(StringType) shouldBe Some("string")
    fhirTypeOf(NullType) shouldBe Some("string")
    fhirTypeOf(BooleanType) shouldBe Some("boolean")
    fhirTypeOf(BinaryType) shouldBe Some("base64Binary")
    fhirTypeOf(DateType) shouldBe Some("date")
    fhirTypeOf(TimestampType) shouldBe Some("dateTime")
  }

  it should "attach the canonical profile url of the mapped data type" in {
    schemaConverter
      .fieldsToSchema(StructField("col", BooleanType), "Schema")
      .dataTypes
      .flatMap(_.headOption.flatMap(_.profiles.flatMap(_.headOption))) shouldBe
      Some("http://hl7.org/fhir/StructureDefinition/boolean")
  }

  it should "report no data type for a Spark type it does not know" in {
    fhirTypeOf(MapType(StringType, StringType)) shouldBe None
  }

  it should "map a nested struct onto a BackboneElement with its fields as child elements" in {
    val struct = StructType(Seq(StructField("code", StringType), StructField("value", IntegerType)))

    val single = schemaConverter.fieldsToSchema(StructField("col", struct), "Schema")
    single.dataTypes.flatMap(_.headOption.map(_.dataType)) shouldBe Some("BackboneElement")
    single.isPrimitive shouldBe false
    single.isArray shouldBe false
    single.maxCardinality shouldBe Some(1)
    single.elements.map(_.map(_.path)) shouldBe Some(Seq("Schema.col.code", "Schema.col.value"))

    val array = schemaConverter.fieldsToSchema(StructField("col", ArrayType(struct)), "Schema")
    array.dataTypes.flatMap(_.headOption.map(_.dataType)) shouldBe Some("BackboneElement")
    array.isArray shouldBe true
    array.maxCardinality shouldBe None // None represents "*"
    array.elements.map(_.size) shouldBe Some(2)
  }

  it should "not prefix the path when no schema name is given" in {
    schemaConverter.fieldsToSchema(StructField("birthDate", DateType), "").path shouldBe "birthDate"
  }

  it should "mark an array element unbounded and a scalar element single" in {
    val array = schemaConverter.fieldsToSchema(StructField("col", ArrayType(StringType)), "Schema")
    array.isArray shouldBe true
    array.maxCardinality shouldBe None // None represents "*"
    array.dataTypes.flatMap(_.headOption.map(_.dataType)) shouldBe Some("string")

    val scalar = schemaConverter.fieldsToSchema(StructField("col", StringType), "Schema")
    scalar.isArray shouldBe false
    scalar.maxCardinality shouldBe Some(1)
  }

  it should "derive the minimum cardinality from nullability" in {
    schemaConverter.fieldsToSchema(StructField("col", StringType, nullable = true), "Schema").minCardinality shouldBe 0
    schemaConverter.fieldsToSchema(StructField("col", StringType, nullable = false), "Schema").minCardinality shouldBe 1
  }

  it should "name the element after the column and prefix its path with the schema" in {
    val element = schemaConverter.fieldsToSchema(StructField("birthDate", DateType), "Ext-patient")
    element.id shouldBe "birthDate"
    element.path shouldBe "Ext-patient.birthDate"
    element.isPrimitive shouldBe true
  }

  /*
   * The read direction (convertSchema) and this write direction are NOT inverses of each other, which is
   * load-bearing knowledge rather than a defect to fix here: changing either table rewrites the
   * StructureDefinitions the server exports for existing projects. The read-direction values quoted below
   * are the ones asserted in SchemaConverter.getSparkType.
   */
  it should "not round-trip the three FHIR types that share a Spark type with another" in {
    fhirTypeOf(TimestampType) shouldBe Some("dateTime") // instant     -> TimestampType -> dateTime
    fhirTypeOf(LongType) shouldBe Some("integer64") // unsignedInt -> LongType      -> integer64
    fhirTypeOf(StringType) shouldBe Some("string") // date/time/code/uri/id -> StringType -> string
  }

  /*
   * convertSchema with the parser of each major FHIR version. Parsing the differential of a logical
   * StructureDefinition is plain JSON work in onFHIR's StructureDefinitionParser (no base FHIR config),
   * so it can be pinned here. R5Parser extends R4Parser and differs only in its type sets, which decide
   * how a choice field such as fixed[x]/pattern[x] is resolved: the converted Spark schema must be the
   * same under both.
   */
  private def schema(fhirVersion: String, extraElements: String = ""): JObject =
    JsonMethods
      .parse(s"""{
        "resourceType": "StructureDefinition",
        "url": "https://example.org/fhir/StructureDefinition/Ext-sample",
        "name": "ext-sample",
        "status": "draft",
        "fhirVersion": "$fhirVersion",
        "kind": "logical",
        "abstract": false,
        "type": "Ext-sample",
        "baseDefinition": "http://hl7.org/fhir/StructureDefinition/Element",
        "derivation": "specialization",
        "differential": { "element": [
          { "id": "Ext-sample", "path": "Ext-sample", "min": 0, "max": "*", "type": [{ "code": "Element" }] },
          { "id": "Ext-sample.pid", "path": "Ext-sample.pid", "min": 1, "max": "1", "type": [{ "code": "id" }] },
          { "id": "Ext-sample.gender", "path": "Ext-sample.gender", "min": 0, "max": "1",
            "type": [{ "code": "code" }], "fixedCode": "female" },
          { "id": "Ext-sample.weight", "path": "Ext-sample.weight", "min": 0, "max": "1", "type": [{ "code": "decimal" }] },
          { "id": "Ext-sample.age", "path": "Ext-sample.age", "min": 0, "max": "1", "type": [{ "code": "integer" }] },
          { "id": "Ext-sample.deceased", "path": "Ext-sample.deceased", "min": 0, "max": "1", "type": [{ "code": "boolean" }] },
          { "id": "Ext-sample.recorded", "path": "Ext-sample.recorded", "min": 1, "max": "1", "type": [{ "code": "instant" }] },
          { "id": "Ext-sample.count", "path": "Ext-sample.count", "min": 0, "max": "1", "type": [{ "code": "unsignedInt" }] },
          { "id": "Ext-sample.diagnosis", "path": "Ext-sample.diagnosis", "min": 0, "max": "*", "type": [{ "code": "string" }],
            "patternString": "x" }
          $extraElements
        ] }
      }""")
      .asInstanceOf[JObject]

  private val expectedSparkSchema = StructType(
    Seq(
      StructField("pid", StringType, nullable = false),
      StructField("gender", StringType, nullable = true),
      StructField("weight", DoubleType, nullable = true),
      StructField("age", IntegerType, nullable = true),
      StructField("deceased", BooleanType, nullable = true),
      StructField("recorded", TimestampType, nullable = false),
      StructField("count", LongType, nullable = true),
      StructField("diagnosis", ArrayType(StringType), nullable = true)
    )
  )

  "convertSchema" should "convert an R4 schema into a Spark schema" in {
    new SchemaConverter(MajorFhirVersion.R4).convertSchema(schema("4.0.1")) shouldBe expectedSparkSchema
  }

  it should "convert the same schema identically with the R5 parser" in {
    new SchemaConverter(MajorFhirVersion.R5).convertSchema(schema("5.0.0")) shouldBe expectedSparkSchema
    new SchemaConverter(MajorFhirVersion.R5).convertSchema(schema("4.0.1")) shouldBe
      new SchemaConverter(MajorFhirVersion.R4).convertSchema(schema("4.0.1"))
  }

  it should "convert an R5 schema whose element is fixed to an R5-only data type" in {
    // fixedInteger64: integer64 is a primitive of R5 only, so only R5Parser resolves the fixed[x] choice
    val r5Only =
      """, { "id": "Ext-sample.total", "path": "Ext-sample.total", "min": 0, "max": "1",
            "type": [{ "code": "integer64" }], "fixedInteger64": "9007199254740993" }"""
    new SchemaConverter(MajorFhirVersion.R5).convertSchema(schema("5.0.0", r5Only)) shouldBe
      expectedSparkSchema.add(StructField("total", StringType, nullable = true))
  }

  it should "reject a major FHIR version it has no parser for" in {
    an[NotImplementedError] should be thrownBy new SchemaConverter("STU3").convertSchema(schema("3.0.2"))
  }
}
