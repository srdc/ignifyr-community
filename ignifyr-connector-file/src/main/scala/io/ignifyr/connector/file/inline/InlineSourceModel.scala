package io.ignifyr.connector.file.inline

import io.ignifyr.engine.model.{MappingJobSourceSettings, MappingSourceBinding}

/**
 * One of the sources of a mapping whose data is given within the mapping job itself rather than read from a file:
 * e.g. rows pasted by a user to test a mapping without a source to read them from. The content is read as a file
 * of the given content type with the same format handler (see
 * [[io.ignifyr.connector.file.format.FileSourceFormat.readInline]]), so the schema of the mapping source types and
 * validates it as for a file.
 *
 * Example: `InlineSource(contentType = "csv", content = "pid,gender\np1,male\np2,female")`
 *
 * @param contentType   content type of the data, e.g. "csv" or "tsv"; "json" and "ndjson" with the format module
 *                      that reads them as files
 * @param content       the data, as the content of a file of that type
 * @param options       further options for the content type, as for a [[io.ignifyr.engine.model.FileSystemSource]]
 *                      (e.g. "sep" for csv)
 * @param preprocessSql SQL query to preprocess the data
 * @param sourceRef     the source settings of the mapping job this source uses (see [[MappingSourceBinding.sourceRef]])
 */
case class InlineSource(
    contentType: String,
    content: String,
    options: Map[String, String] = Map.empty[String, String],
    override val preprocessSql: Option[String] = None,
    override val sourceRef: Option[String] = None
) extends MappingSourceBinding {
  override def withPreprocessSql(preprocessSql: Option[String]): MappingSourceBinding =
    copy(preprocessSql = preprocessSql)

  /** Shown in errors and logs instead of the whole content */
  override def toString: String =
    s"InlineSource($contentType, ${content.length} characters, $options, $preprocessSql, $sourceRef)"
}

/**
 * The source settings of the [[InlineSource]]s of a mapping job: only who the data comes from, since it is within
 * the job. Never a stream.
 *
 * @param name      human friendly name for the source organization of the data
 * @param sourceUri computer friendly canonical url indicating the source of the data (may be used for
 *                  Resource.meta.source)
 */
case class InlineSourceSettings(name: String, sourceUri: String) extends MappingJobSourceSettings
