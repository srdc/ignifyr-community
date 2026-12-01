package io.ignifyr.connector.sql

import com.typesafe.scalalogging.Logger
import io.ignifyr.engine.data.read.BaseDataSourceReader
import io.ignifyr.engine.model.exception.FhirMappingException
import io.ignifyr.engine.model.{SqlSource, SqlSourceSettings}
import org.apache.spark.sql.execution.datasources.jdbc.JDBCOptions
import org.apache.spark.sql.jdbc.JdbcDialects
import org.apache.spark.sql.types.{StringType, StructType, TimestampType}
import org.apache.spark.sql.{DataFrame, SparkSession}

import java.sql.Types
import java.time.LocalDateTime
import scala.util.Using

/**
 *
 * @param spark
 */
class SqlSourceReader(spark: SparkSession) extends BaseDataSourceReader[SqlSource, SqlSourceSettings] {

  private val logger: Logger = Logger(this.getClass)

  /**
   * Read the source data from relational database systems through SQL
   *
   * @param mappingSourceBinding     Configuration information for the mapping source
   * @param mappingJobSourceSettings Common settings for the source system
   * @param schema                   Schema for the source data
   * @param timeRange                Time range for the data to read if given
   * @param jobId                    The identifier of mapping job which executes the mapping
   * @return
   */
  override def read(
      mappingSourceBinding: SqlSource,
      mappingJobSourceSettings: SqlSourceSettings,
      schema: Option[StructType],
      timeRange: Option[(LocalDateTime, LocalDateTime)] = Option.empty,
      jobId: Option[String]
  ): DataFrame = {

    if (mappingSourceBinding.tableName.isDefined && mappingSourceBinding.query.isDefined) {
      throw FhirMappingException(
        s"Both table name: ${mappingSourceBinding.tableName.get} and query: ${mappingSourceBinding.query.get} should not be specified at the same time."
      )
    }
    if (mappingSourceBinding.tableName.isEmpty && mappingSourceBinding.query.isEmpty) {
      throw FhirMappingException(
        s"Both table name and query cannot be empty at the same time. One of them must be provided."
      )
    }

    // As in spark jdbc read docs, instead of a full table you could also use a sub-query in parentheses.
    val dbTable: String = mappingSourceBinding.tableName.getOrElse({
      var query: String = mappingSourceBinding.query.get
      if (timeRange.isDefined) {
        val (fromTs, toTs) = timeRange.get
        query = query.replace("$fromTs", "'" + fromTs.toString + "'").replace("$toTs", "'" + toTs.toString + "'")
      }
      s"( $query ) queryGeneratedTable"
    })

    val jdbcParameters: Map[String, String] = Map(
      "url" -> mappingJobSourceSettings.databaseUrl,
      "dbtable" -> dbTable,
      "user" -> mappingJobSourceSettings.username,
      "password" -> mappingJobSourceSettings.password
    ) ++ mappingSourceBinding.options

    val reader = spark.read.format("jdbc").options(jdbcParameters)

    // Apply schema via customSchema if provided
    val readerWithSchema = schema match {
      case Some(s) =>
        // Source dateTime fields are represented as strings by SchemaConverter. Reading a native
        // JDBC timestamp as STRING delegates formatting to the driver (DB2 appends ".0"). Keep
        // those fields as timestamps so the existing Row-to-JSON conversion retains its format.
        // The native types come from java.sql.Types: Spark maps TIME to TimestampType too, but a
        // TIME column must stay text, or a FHIR time arrives as "1970-01-01 HH:mm:ss".
        val jdbcColumnTypes =
          if (s.fields.exists(_.dataType == StringType)) SqlSourceReader.readJdbcColumnTypes(jdbcParameters)
          else Seq.empty
        reader.option(
          "customSchema",
          SqlSourceReader.toCustomSchema(
            s,
            jdbcColumnTypes,
            spark.conf.get("spark.sql.caseSensitive", "false").toBoolean
          )
        )
      case None =>
        reader
    }
    readerWithSchema.load()
  }

}

object SqlSourceReader {

  /**
   * Converts a Spark {@link StructType} schema into a JDBC-compatible
   * {@code customSchema} definition string.
   *
   * <p>
   * Spark's JDBC data source does not have {@code schema(...)}
   * when reading from a database. Instead, it allows enforcing column types
   * at read time via the {@code customSchema} option. This method translates
   * a {@link StructType} into the format expected by that option.
   * </p>
   *
   * <p>
   * Example:
   * <pre>
   * StructType(
   * StructField("id", IntegerType),
   * StructField("value", StringType),
   * StructField("event_time", TimestampType)
   * )
   * </pre>
   *
   * will be converted to:
   *
   * <pre>
   * "id INT, value STRING, event_time TIMESTAMP"
   * </pre>
   * </p>
   *
   * @param schema the Spark {@link StructType} defining the expected column names
   *               and data types
   * @param jdbcColumnTypes native column names and their {@link java.sql.Types} codes, before
   *                        applying the source schema
   * @param caseSensitive whether column names are resolved case-sensitively
   * @return a string suitable for Spark JDBC reads, preserving native timestamps requested as text
   */
  private[sql] def toCustomSchema(
      schema: StructType,
      jdbcColumnTypes: Seq[(String, Int)],
      caseSensitive: Boolean
  ): String =
    schema.fields
      .map { f =>
        val nativeType = jdbcColumnTypes.collectFirst {
          case (name, sqlType) if (if (caseSensitive) name == f.name else name.equalsIgnoreCase(f.name)) => sqlType
        }
        val readType =
          if (f.dataType == StringType && nativeType.exists(NativeTimestampTypes.contains)) TimestampType
          else f.dataType
        s"${f.name} ${readType.sql}"
      }
      .mkString(", ")

  /**
   * JDBC types read as a timestamp even when the source schema asks for text. TIME and
   * TIME_WITH_TIMEZONE are deliberately absent: they carry no date, so they stay text.
   */
  private val NativeTimestampTypes: Set[Int] = Set(Types.TIMESTAMP, Types.TIMESTAMP_WITH_TIMEZONE)

  /**
   * Reads the native column names and {@link java.sql.Types} codes of the source from JDBC
   * metadata, without fetching rows. Uses Spark's own connection factory and schema query, so the
   * `driver` option and connection properties apply exactly as they do for the actual read.
   *
   * @param jdbcParameters the options of the Spark JDBC read (url, dbtable, user, password, ...)
   * @return the columns in result-set order
   */
  private[sql] def readJdbcColumnTypes(jdbcParameters: Map[String, String]): Seq[(String, Int)] = {
    val options = new JDBCOptions(jdbcParameters - "customSchema")
    val dialect = JdbcDialects.get(options.url)
    Using.Manager { use =>
      val connection = use(dialect.createConnectionFactory(options)(-1))
      val statement = use(connection.prepareStatement(dialect.getSchemaQuery(options.tableOrQuery)))
      statement.setQueryTimeout(options.queryTimeout)
      val meta = use(statement.executeQuery()).getMetaData
      (1 to meta.getColumnCount).map(i => meta.getColumnLabel(i) -> meta.getColumnType(i))
    }.get
  }

}
