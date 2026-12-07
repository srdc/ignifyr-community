package io.ignifyr.connector.file.format

import io.ignifyr.connector.file.inline.InlineSource
import io.ignifyr.engine.model.{FileSystemSource, FileSystemSourceSettings}
import io.ignifyr.engine.spi.{DiscoveredColumn, DiscoveryProblem}
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.{DataFrame, SparkSession}

import java.nio.file.Path

/**
 * A file *source* format handler contributed to the file connector: given a resolved path it turns
 * one file content type (e.g. `csv`, `json`, `parquet`) into a Spark [[DataFrame]].
 *
 * This is a sub-SPI owned by `ignifyr-connector-file` and discovered through its own
 * [[java.util.ServiceLoader]] (a `META-INF/services/io.ignifyr.connector.file.format.FileSourceFormat`
 * entry per module), so additional formats — e.g. the enterprise `ignifyr-format-json` — plug in
 * without the engine or the file connector knowing about them. The engine stays entirely ignorant
 * of file formats; only the file connector dispatches on content type.
 *
 * Cross-cutting concerns (path resolution, the streaming directory check, the streaming
 * filename-logging column, and the `distinct` option) are handled once by
 * [[io.ignifyr.connector.file.FileDataSourceReader]]; a format only produces the raw frame.
 */
trait FileSourceFormat {

  /** Content types (as they appear in `FileSystemSource.contentType`) this format reads. */
  def contentTypes: Seq[String]

  /** Reads the raw frame for the given context (no filename column, no `distinct` applied). */
  def read(ctx: FileSourceReadContext): DataFrame

  /**
   * Describes the columns of one file for source discovery, reading as little of it as the format allows: its own
   * schema (`typeOrigin` declared, e.g. Parquet), or its header and first record (`typeOrigin` sampled, e.g. CSV).
   * Whatever is read is used for the column names and types only and never returned.
   *
   * The default describes nothing: a format that does not override it has its files reported as unsupported.
   *
   * @return the columns in file order, or why the file cannot be described ([[DiscoveryProblem]]); the problem's
   *         message quotes no file content
   */
  def describe(ctx: FileDescribeContext): Either[DiscoveryProblem, Seq[DiscoveredColumn]] =
    Left(
      DiscoveryProblem(
        DiscoveryProblem.Unsupported,
        s"The ${ctx.mappingSourceBinding.contentType} format cannot describe its files"
      )
    )

  /**
   * Whether this format reads data given within the mapping job ([[InlineSource]]) as well, i.e. implements
   * [[readInline]]. A binary format (e.g. parquet) does not.
   */
  def readsInline: Boolean = false

  /**
   * Reads data given within the mapping job as the content of a file of this format: with the same options and the
   * same use of the schema as [[read]], so that the data reads as it would from a file. Only called when
   * [[readsInline]].
   */
  def readInline(ctx: InlineSourceReadContext): DataFrame =
    throw new UnsupportedOperationException(s"${getClass.getName} does not read data given inline.")
}

/**
 * Everything a [[FileSourceFormat]] needs to describe a file for source discovery.
 *
 * @param path                 the resolved file (or directory, e.g. a Parquet folder written by Spark)
 * @param mappingSourceBinding the binding that reads the file (content type, options such as `sep` or `header`)
 * @param spark                the Spark session, for a format that needs it; taken only when called
 */
case class FileDescribeContext(path: Path, mappingSourceBinding: FileSystemSource, spark: () => SparkSession)

/**
 * Everything a [[FileSourceFormat]] needs, prepared by the reader.
 *
 * @param spark                    the Spark session
 * @param finalPath                the fully-resolved file/directory path to read
 * @param isZipFile                whether `mappingSourceBinding.path` points to a `.zip` archive
 * @param mappingSourceBinding     the source binding (content type, options, preprocessSql, ...)
 * @param mappingJobSourceSettings the job-level source settings (data folder, `asStream`, ...)
 * @param schema                   optional schema supplied by the mapping definition
 */
case class FileSourceReadContext(
    spark: SparkSession,
    finalPath: String,
    isZipFile: Boolean,
    mappingSourceBinding: FileSystemSource,
    mappingJobSourceSettings: FileSystemSourceSettings,
    schema: Option[StructType]
)

/**
 * Everything a [[FileSourceFormat]] needs to read data given within the mapping job.
 *
 * @param spark  the Spark session
 * @param source the source binding with the data (content type, content, options, preprocessSql, ...)
 * @param schema optional schema supplied by the mapping definition
 */
case class InlineSourceReadContext(spark: SparkSession, source: InlineSource, schema: Option[StructType])
