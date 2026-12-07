package io.ignifyr.connector.file.inline

import io.ignifyr.connector.file.format.{FileFormatRegistry, InlineSourceReadContext}
import io.ignifyr.engine.data.read.BaseDataSourceReader
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.{DataFrame, SparkSession}

import java.time.LocalDateTime

/**
 * Reader of the data given within a mapping job ([[InlineSource]]). The content is read by the format handler of
 * its content type, as a file of that type would be, so the same options apply and the schema of the mapping
 * source types the data the same way.
 *
 * @param spark Spark session
 */
class InlineDataSourceReader(spark: SparkSession) extends BaseDataSourceReader[InlineSource, InlineSourceSettings] {

  /**
   * Reads the given data.
   *
   * @throws IllegalArgumentException If the format of the content type cannot read data given inline (e.g. parquet).
   * @throws io.ignifyr.connector.file.format.MissingFileFormatException If no format handler is registered for the
   *                                                                     content type.
   */
  override def read(
      mappingSourceBinding: InlineSource,
      mappingJobSourceSettings: InlineSourceSettings,
      schema: Option[StructType],
      timeRange: Option[(LocalDateTime, LocalDateTime)] = Option.empty,
      jobId: Option[String] = Option.empty
  ): DataFrame = {
    val format = FileFormatRegistry.sourceFormat(mappingSourceBinding.contentType)
    if (!format.readsInline)
      throw new IllegalArgumentException(
        s"Data of the content type '${mappingSourceBinding.contentType}' cannot be given inline; give it in a file instead."
      )
    val df = format.readInline(InlineSourceReadContext(spark, mappingSourceBinding, schema))
    if (mappingSourceBinding.options.get("distinct").contains("true")) df.distinct() else df
  }
}
