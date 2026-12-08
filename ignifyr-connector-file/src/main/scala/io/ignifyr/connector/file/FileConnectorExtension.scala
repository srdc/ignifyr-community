package io.ignifyr.connector.file

import com.typesafe.config.Config
import io.ignifyr.connector.file.format.FileFormatRegistry
import io.ignifyr.connector.file.inline.{InlineDataSourceReader, InlineSource, InlineSourceSettings}
import io.ignifyr.engine.data.read.BaseDataSourceReader
import io.ignifyr.engine.model.{
  FileSystemSource,
  FileSystemSourceSettings,
  MappingJobSourceSettings,
  MappingSourceBinding
}
import io.ignifyr.engine.spi.{IgnifyrExtension, SourceConnector, SourceDiscoverer}
import org.apache.spark.sql.SparkSession

/**
 * [[IgnifyrExtension]] for the community file connector: contributes the file-system source reader, the reader of
 * the data given within a mapping job ([[InlineSource]], read with the same file formats; its job models are
 * contributed through [[jobModelClasses]]), and a [[FileSourceDiscoverer]] listing the files of a data folder with
 * their columns.
 * The set of file *formats* it reads (csv/tsv/parquet/...) is a separate, connector-local sub-SPI
 * discovered via the [[io.ignifyr.connector.file.format.FileFormatRegistry]], so enterprise format
 * modules can add JSON-source support without touching the engine. The file-system *sink* lives in
 * its own module, `ignifyr-sink-file`.
 */
class FileConnectorExtension extends IgnifyrExtension {

  override val id: String = "connector-file"

  /**
   * Force the source-format registry to materialize at engine startup (this runs during
   * `ExtensionRegistry` load), so a duplicate source-format registration fails fast here rather
   * than mid-job on first read — mirroring the engine's `ExtensionRegistry.init()`. Only reads
   * the classpath (ServiceLoader); does not touch the SparkSession.
   */
  override def initialize(config: Config): Unit = {
    FileFormatRegistry.sourceFormats
    ()
  }

  override def jobModelClasses: Seq[Class[_]] = Seq(classOf[InlineSource], classOf[InlineSourceSettings])

  override def sourceConnectors: Seq[SourceConnector] = Seq(
    new SourceConnector {
      override val id: String = "file"
      override val bindingClass: Class[_ <: MappingSourceBinding] = classOf[FileSystemSource]
      override val settingsClass: Class[_ <: MappingJobSourceSettings] = classOf[FileSystemSourceSettings]
      override def createReader(spark: SparkSession): BaseDataSourceReader[_, _] = new FileDataSourceReader(spark)
    },
    new SourceConnector {
      override val id: String = "inline"
      override val bindingClass: Class[_ <: MappingSourceBinding] = classOf[InlineSource]
      override val settingsClass: Class[_ <: MappingJobSourceSettings] = classOf[InlineSourceSettings]
      override def createReader(spark: SparkSession): BaseDataSourceReader[_, _] = new InlineDataSourceReader(spark)
    }
  )

  override def sourceDiscoverers: Seq[SourceDiscoverer] = Seq(new FileSourceDiscoverer())

  /**
   * Surface the connector-local file-format sub-registry (its own ServiceLoader) to `list-plugins`,
   * which the engine cannot introspect on its own — so the installed source formats (community
   * csv/tsv/parquet, plus any enterprise format-* modules on the classpath) still show up in the
   * plugin listing.
   */
  override def extraCapabilities: Seq[String] = Seq(
    s"file source formats: ${FileFormatRegistry.sourceFormats.keys.toSeq.sorted.mkString(", ")}",
    s"inline source formats: ${FileFormatRegistry.sourceFormats.filter(_._2.readsInline).keys.toSeq.sorted.mkString(", ")}"
  )
}
