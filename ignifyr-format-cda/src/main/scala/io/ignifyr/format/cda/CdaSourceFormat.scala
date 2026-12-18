package io.ignifyr.format.cda

import io.ignifyr.connector.file.format.{FileSourceFormat, FileSourceReadContext, InlineSourceReadContext}
import org.apache.hadoop.fs.Path
import org.apache.hadoop.util.StringUtils
import org.apache.spark.sql.{DataFrame, Dataset, Encoders, SparkSession}

import java.io.{FilterInputStream, InputStream, StringReader}
import java.time.ZoneId
import java.util.zip.ZipInputStream
import scala.util.{Try, Using}

/**
 * The HL7 CDA file *source* format, content type `cda`: reads CDA R2 documents (e.g. C-CDA R2.1) as one row per
 * document, converted by [[CdaDocumentConverter]] into a nested structure FHIRPath navigates, e.g.
 * `recordTarget.patientRole.patient.name.given`.
 *
 * The path of a source binding is a document, a folder (its `.xml` files, not those of its sub-folders) or a zip
 * archive (its `.xml` entries). A document can also be given within the mapping job (`InlineSource`). Options of the
 * source binding:
 *  - `timeZone`: the zone (e.g. `America/New_York` or `-05:00`) of the TS values with a time but no offset, for their
 *    `_fhirDateTime`; without it such a value gives its date only.
 *
 * Every document's JSON is read by Spark with every value a string, so a code or a time keeps its text. A document
 * that cannot be read (not XML, not a CDA document) fails the read, naming the file. Streaming is not supported.
 */
class CdaSourceFormat extends FileSourceFormat {

  override val contentTypes: Seq[String] = Seq(CdaSourceFormat.ContentType)

  override def read(ctx: FileSourceReadContext): DataFrame = {
    if (ctx.mappingJobSourceSettings.asStream)
      throw new UnsupportedOperationException("The cda format does not read streams: give a batch source.")
    val options = CdaSourceFormat.conversionOptions(ctx.mappingSourceBinding.options)
    val documents =
      if (ctx.isZipFile) CdaSourceFormat.zipDocuments(ctx.spark, ctx.finalPath, options)
      else CdaSourceFormat.fileDocuments(ctx.spark, ctx.finalPath, options)
    CdaSourceFormat.toDataFrame(ctx.spark, documents)
  }

  override val readsInline: Boolean = true

  /** Reads one CDA document given as the content. */
  override def readInline(ctx: InlineSourceReadContext): DataFrame = {
    val options = CdaSourceFormat.conversionOptions(ctx.source.options)
    val json = CdaDocumentConverter.toJson(new StringReader(ctx.source.content), "inline", options)
    CdaSourceFormat.toDataFrame(ctx.spark, ctx.spark.createDataset(Seq(json))(Encoders.STRING))
  }
}

object CdaSourceFormat {

  /** The content type of a CDA source binding */
  final val ContentType = "cda"

  /** The source binding option giving the zone of TS values without an offset */
  final val TimeZoneOption = "timeZone"

  private[cda] def conversionOptions(bindingOptions: Map[String, String]): CdaDocumentConverter.Options =
    CdaDocumentConverter.Options(
      timeZone = bindingOptions.get(TimeZoneOption).map { zone =>
        Try(ZoneId.of(zone)).getOrElse(
          throw new IllegalArgumentException(s"The '$TimeZoneOption' option of a cda source is not a time zone: $zone")
        )
      }
    )

  /** Whether a file or zip entry name is that of an XML document (not a hidden or a macOS resource-fork file) */
  private[cda] def isXmlDocument(name: String): Boolean = {
    val baseName = name.substring(name.lastIndexOf('/') + 1)
    baseName.toLowerCase.endsWith(".xml") && !baseName.startsWith(".") && !baseName.startsWith("_") &&
    !name.contains("__MACOSX/")
  }

  /** The documents of a file, or of the XML files of a folder, as JSON */
  private def fileDocuments(
      spark: SparkSession,
      path: String,
      options: CdaDocumentConverter.Options
  ): Dataset[String] = {
    val hadoopPath = new Path(path)
    val fs = hadoopPath.getFileSystem(spark.sparkContext.hadoopConfiguration)
    val status = fs.getFileStatus(hadoopPath)
    val files =
      if (status.isDirectory)
        fs.listStatus(hadoopPath)
          .filter(s => s.isFile && isXmlDocument(s.getPath.getName))
          .map(_.getPath.toString)
          .sorted
          .toSeq
      else Seq(status.getPath.toString)
    if (files.isEmpty) spark.emptyDataset(Encoders.STRING)
    else {
      val documents = spark.sparkContext
        .binaryFiles(files.map(StringUtils.escapeString).mkString(","))
        .map { case (file, stream) =>
          Using.resource(stream.open())(in => CdaDocumentConverter.toJson(in, file, options))
        }
      spark.createDataset(documents)(Encoders.STRING)
    }
  }

  /** The documents of the XML entries of a zip archive, as JSON */
  private def zipDocuments(
      spark: SparkSession,
      path: String,
      options: CdaDocumentConverter.Options
  ): Dataset[String] = {
    val documents = spark.sparkContext
      .binaryFiles(path)
      .flatMap { case (archive, stream) =>
        Using.resource(new ZipInputStream(stream.open())) { zip =>
          Iterator
            .continually(zip.getNextEntry)
            .takeWhile(_ != null)
            .filter(entry => !entry.isDirectory && isXmlDocument(entry.getName))
            // the JDK's StAX reader closes the stream it reads when it closes: shield the archive's stream from it
            .map(entry =>
              CdaDocumentConverter.toJson(new UnclosableInputStream(zip), s"$archive!/${entry.getName}", options)
            )
            .toList
        }
      }
    spark.createDataset(documents)(Encoders.STRING)
  }

  /** A stream whose `close` leaves the underlying stream open, for reading the entries of an archive one by one */
  private final class UnclosableInputStream(in: InputStream) extends FilterInputStream(in) {
    override def close(): Unit = ()
  }

  /** One row per document, every value a string */
  private def toDataFrame(spark: SparkSession, documents: Dataset[String]): DataFrame =
    spark.read.option("primitivesAsString", "true").json(documents)
}
