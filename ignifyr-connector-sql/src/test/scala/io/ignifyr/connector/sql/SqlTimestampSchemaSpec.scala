package io.ignifyr.connector.sql

import org.apache.spark.sql.types._
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.sql.Types

class SqlTimestampSchemaSpec extends AnyFlatSpec with Matchers {

  "SQL schema enforcement" should "retain native timestamps requested as text for mapping compatibility" in {
    val requested = new StructType().add("event_time", StringType).add("event_tz", StringType)
    val native = Seq("event_time" -> Types.TIMESTAMP, "event_tz" -> Types.TIMESTAMP_WITH_TIMEZONE)
    SqlSourceReader.toCustomSchema(requested, native, caseSensitive = false) shouldBe
      "event_time TIMESTAMP, event_tz TIMESTAMP"
  }

  it should "keep native TIME columns requested as text as text" in {
    val requested = new StructType().add("at_time", StringType).add("at_time_tz", StringType)
    val native = Seq("at_time" -> Types.TIME, "at_time_tz" -> Types.TIME_WITH_TIMEZONE)
    SqlSourceReader.toCustomSchema(requested, native, caseSensitive = false) shouldBe
      "at_time STRING, at_time_tz STRING"
  }

  it should "keep real text columns as text and enforce other requested types" in {
    val requested = new StructType().add("description", StringType).add("amount", DoubleType)
    val native = Seq("description" -> Types.VARCHAR, "amount" -> Types.INTEGER)
    SqlSourceReader.toCustomSchema(requested, native, caseSensitive = false) shouldBe
      "description STRING, amount DOUBLE"
  }

  it should "match JDBC column casing according to Spark case sensitivity" in {
    val requested = new StructType().add("event_time", StringType)
    val native = Seq("EVENT_TIME" -> Types.TIMESTAMP)
    SqlSourceReader.toCustomSchema(requested, native, caseSensitive = false) shouldBe "event_time TIMESTAMP"
    SqlSourceReader.toCustomSchema(requested, native, caseSensitive = true) shouldBe "event_time STRING"
  }

  it should "leave explicit timestamp requests and unrelated columns unchanged" in {
    val requested = new StructType().add("event_time", TimestampType).add("missing", StringType)
    val native = Seq("event_time" -> Types.TIMESTAMP)
    SqlSourceReader.toCustomSchema(requested, native, caseSensitive = false) shouldBe
      "event_time TIMESTAMP, missing STRING"
  }
}
