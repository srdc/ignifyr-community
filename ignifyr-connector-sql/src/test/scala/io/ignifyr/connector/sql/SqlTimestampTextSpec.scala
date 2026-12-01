package io.ignifyr.connector.sql

import io.ignifyr.engine.mapping.MappingTaskExecutor
import io.ignifyr.engine.model.{SqlSource, SqlSourceSettings}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types.{StringType, StructField, StructType}
import org.json4s.JsonAST.JString
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.lang.reflect.{InvocationHandler, InvocationTargetException, Method, Proxy}
import java.sql.{Connection, Driver, DriverManager, DriverPropertyInfo, ResultSet, Types}
import java.util.Properties
import java.util.logging.Logger

/**
 * Reproduces the "timestamp text" bug: with a DB2 source, a TIMESTAMP column reaches the
 * mapping as `2024-03-03 10:00:00.0` instead of the `yyyy-MM-dd HH:mm:ss`.
 *
 * Mechanism: a FHIR `dateTime` source-schema element converts to Spark `StringType`
 * (SchemaConverter), and `SqlSourceReader` enforces the schema through JDBC
 * `customSchema`. Spark then reads the column with `ResultSet.getString`, so the text is whatever the
 * driver produces.
 *
 * The DB2 JCC driver cannot be used here (banned from community modules), so [[Db2LikeDriver]]
 * wraps H2 and answers `getString` on TIMESTAMP columns with `java.sql.Timestamp.toString`.
 * Plain H2 2.x already returns `yyyy-MM-dd HH:mm:ss` from `getString`, which
 * is why the bug is invisible against H2 alone.
 */
class SqlTimestampTextSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll {

  private val h2Url = "jdbc:h2:mem:timestampTextDb;DB_CLOSE_DELAY=-1;DATABASE_TO_UPPER=FALSE"

  private lazy val spark: SparkSession =
    SparkSession.builder().master("local[1]").appName("SqlTimestampTextSpec").getOrCreate()

  // What a source schema declaring `start_ts` as FHIR dateTime converts to.
  private val dateTimeSchema = StructType(
    Seq(StructField("id", StringType), StructField("start_ts", StringType))
  )

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    val con = DriverManager.getConnection(h2Url)
    try {
      con
        .createStatement()
        .execute(
          """CREATE TABLE encounters (id VARCHAR(10), start_ts TIMESTAMP);
          |INSERT INTO encounters VALUES ('e1', TIMESTAMP '2024-03-03 10:00:00');""".stripMargin
        )
    } finally con.close()
  }

  override protected def afterAll(): Unit = {
    val con = DriverManager.getConnection(h2Url)
    try con.createStatement().execute("DROP TABLE encounters")
    finally con.close()
    super.afterAll()
  }

  /** Reads the table through SqlSourceReader and returns start_ts as the mapping sees it. */
  private def startTsAsSeenByMapping(databaseUrl: String, options: Map[String, String]): Any = {
    val df = new SqlSourceReader(spark).read(
      SqlSource(tableName = Some("encounters"), options = options),
      SqlSourceSettings("test-db", "urn:test-db", databaseUrl, "", ""),
      Some(dateTimeSchema),
      jobId = None
    )
    val row = df.collect().head
    MappingTaskExecutor.convertRowToJObject(row) \ "start_ts"
  }

  "A TIMESTAMP column declared as dateTime" should
    "reach the mapping as yyyy-MM-dd HH:mm:ss from a DB2-like driver" in {
      startTsAsSeenByMapping(
        Db2LikeDriver.UrlPrefix + h2Url.stripPrefix("jdbc:h2:"),
        Map("driver" -> classOf[Db2LikeDriver].getName)
      ) shouldBe JString("2024-03-03 10:00:00")
    }

  it should "reach the mapping as yyyy-MM-dd HH:mm:ss from H2 (control)" in {
    startTsAsSeenByMapping(h2Url, Map.empty) shouldBe JString("2024-03-03 10:00:00")
  }

  "A TIME column declared as FHIR time" should "reach the mapping as HH:mm:ss" in {
    val df = new SqlSourceReader(spark).read(
      SqlSource(query = Some("SELECT id, TIME '10:15:00' AS at_time FROM encounters")),
      SqlSourceSettings("test-db", "urn:test-db", h2Url, "", ""),
      Some(StructType(Seq(StructField("id", StringType), StructField("at_time", StringType)))),
      jobId = None
    )
    MappingTaskExecutor.convertRowToJObject(df.collect().head) \ "at_time" shouldBe JString("10:15:00")
  }
}

object Db2LikeDriver {
  val UrlPrefix = "jdbc:db2like:"
}

/**
 * Test-only JDBC driver: delegates to H2, except that `ResultSet.getString` on a TIMESTAMP column
 * returns `java.sql.Timestamp.toString` (`2024-03-03 10:00:00.0`), the text the DB2 report shows.
 * Spark instantiates it by class name through the `driver` option.
 */
class Db2LikeDriver extends Driver {
  private val h2 = new org.h2.Driver()

  override def acceptsURL(url: String): Boolean = url != null && url.startsWith(Db2LikeDriver.UrlPrefix)

  override def connect(url: String, info: Properties): Connection =
    if (!acceptsURL(url)) null
    else wrap(h2.connect("jdbc:h2:" + url.stripPrefix(Db2LikeDriver.UrlPrefix), info))

  override def getPropertyInfo(url: String, info: Properties): Array[DriverPropertyInfo] = Array.empty
  override def getMajorVersion: Int = 1
  override def getMinorVersion: Int = 0
  override def jdbcCompliant(): Boolean = false
  override def getParentLogger: Logger = Logger.getGlobal

  /** Proxies a JDBC object, wrapping every Statement/ResultSet it hands out. */
  private def wrap[T <: AnyRef](target: T): T = {
    val interfaces = allInterfaces(target.getClass)
    val handler = new InvocationHandler {
      override def invoke(proxy: Any, method: Method, args: Array[AnyRef]): AnyRef = target match {
        case rs: ResultSet if method.getName == "getString" && isTimestampColumn(rs, args.head) =>
          val ts = args.head match {
            case i: Integer => rs.getTimestamp(i.intValue())
            case label: String => rs.getTimestamp(label)
          }
          if (ts == null) null else ts.toString
        case _ =>
          val result =
            try method.invoke(target, Option(args).getOrElse(Array.empty[AnyRef]): _*)
            catch { case e: InvocationTargetException => throw e.getCause }
          result match {
            case r: ResultSet => wrap(r)
            case s: java.sql.Statement => wrap(s)
            case other => other
          }
      }
    }
    Proxy.newProxyInstance(getClass.getClassLoader, interfaces, handler).asInstanceOf[T]
  }

  private def isTimestampColumn(rs: ResultSet, column: AnyRef): Boolean = {
    val index = column match {
      case i: Integer => i.intValue()
      case label: String => rs.findColumn(label)
    }
    rs.getMetaData.getColumnType(index) == Types.TIMESTAMP
  }

  private def allInterfaces(c: Class[_]): Array[Class[_]] =
    Iterator
      .iterate[Class[_]](c)(_.getSuperclass)
      .takeWhile(_ != null)
      .flatMap(_.getInterfaces)
      .toArray
      .distinct
}
