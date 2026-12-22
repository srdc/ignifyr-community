package io.ignifyr.test.engine.execution

import org.apache.pekko.actor.ActorSystem
import io.ignifyr.engine.config.IgnifyrConfig
import io.ignifyr.engine.execution.RunningJobRegistry
import io.ignifyr.engine.model._
import io.ignifyr.engine.util.FileUtils
import org.apache.spark.SparkContext
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.streaming.StreamingQuery
import org.mockito.MockitoSugar._
import org.mockito.{ArgumentCaptor, ArgumentMatchers}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.io.{File, PrintWriter}
import java.nio.file.Paths
import scala.concurrent.duration.DurationInt
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.language.postfixOps

class RunningJobRegistryTest extends AnyFlatSpec with Matchers {

  implicit val actorSystem: ActorSystem = ActorSystem("ignifyrEngineTest")
  implicit val executionContext: ExecutionContext = actorSystem.getDispatcher
  val mockSparkSession: SparkSession = getMockSparkSession()
  val runningTaskRegistry: RunningJobRegistry = new RunningJobRegistry(mockSparkSession)

  "RunningJobRegistryTest" should "cache a StreamingQuery" in {
    val input = getTestInput("j", "e", Seq("m"))
    val jobSubmissionFuture = runningTaskRegistry.registerStreamingQuery(input._1, input._2.head, input._3)

    Await.result(jobSubmissionFuture, 10 seconds)
    runningTaskRegistry.getRunningExecutions().size shouldBe 0
  }

  "it" should "stop all StreamingQueries associated with a job" in {
    val input1 = getTestInput("j2", "e", Seq("m1"))
    val input2 = getTestInput("j2", "e", Seq("m2"))
    val streamingQueryFuture = input1._3
    val streamingQueryFuture2 = input2._3
    val taskFuture1 = runningTaskRegistry.registerStreamingQuery(input1._1, input1._2.head, streamingQueryFuture)
    val taskFuture2 = runningTaskRegistry.registerStreamingQuery(input2._1, input2._2.head, streamingQueryFuture2)

    Await.result(taskFuture1, 10 seconds)
    Await.result(taskFuture2, 10 seconds)

    runningTaskRegistry.stopJobExecution("j2", "e")
    verify(streamingQueryFuture.value.get.get).stop()
    verify(streamingQueryFuture2.value.get.get).stop()
    runningTaskRegistry.getRunningExecutions().contains("j2") shouldBe false
  }

  "it" should "stop StreamingQuery associated with a mapping" in {
    val input = getTestInput("j3", "e", Seq("m"))
    val taskFuture = runningTaskRegistry.registerStreamingQuery(input._1, input._2.head, input._3)

    Await.result(taskFuture, 10 seconds)

    runningTaskRegistry.stopMappingExecution("j3", "e", "m")
    verify(input._3.value.get.get).stop()
    runningTaskRegistry.getRunningExecutions().contains("j3") shouldBe false
  }

  "it" should "register batch jobs" in {
    val input = getTestInput("j4", "e", Seq("m1", "m2"), false)
    runningTaskRegistry.registerBatchJob(
      input._1,
      Some(
        Future.apply(
          Thread.sleep(1000)
        )
      ),
      ""
    )
    runningTaskRegistry.getRunningExecutions()("j4").head._2 shouldEqual Seq("m1", "m2")

    val booleanCapturer: ArgumentCaptor[Boolean] = ArgumentCaptor.forClass(classOf[Boolean])
    verify(mockSparkSession.sparkContext).setJobGroup(
      ArgumentMatchers.anyString(),
      ArgumentMatchers.anyString(),
      booleanCapturer.capture()
    )
    booleanCapturer.getValue shouldBe true

    // Wait for the Future to complete
    Thread.sleep(1500)

    // Entry for the job and execution should have removed after the future completes
    runningTaskRegistry.getRunningExecutions().contains("j4") shouldBe false
  }

  /*
   * The contract `registerBatchJob` documents, and the reason it chains with `andThen` rather than
   * `onComplete`: the future it hands back completes only after `handleCompletedBatchJob` — input
   * archiving plus deregistration — has already run. The one-shot batch CLI awaits exactly this future
   * and then calls System.exit(0), so if it completed on the raw mapping-task future instead, the JVM
   * could exit mid-archive and `archiveMode = archive|delete` would silently leave inputs in place.
   */
  "it" should "complete the returned future only after the processed inputs have been archived" in {
    val sourceFolder = "test-batch-completion"
    val inputFile = FileUtils.getPath(sourceFolder, "input.csv").toFile
    inputFile.getParentFile.mkdirs()
    val writer = new PrintWriter(inputFile)
    writer.write("pid\np1")
    writer.close()

    // The archiver preserves the input's path underneath the configured archive folder.
    val relativePath = FileUtils.getPath("").toAbsolutePath.relativize(inputFile.toPath.toAbsolutePath)
    val archivedFile = Paths.get(IgnifyrConfig.engineConfig.archiveFolder, relativePath.toString).toFile

    val execution = batchExecutionWithArchiving("j5", "e5", sourceFolder, "input.csv")
    inputFile.exists() shouldBe true
    archivedFile.exists() shouldBe false

    // A mapping-task future that finishes a little after registration, as a real batch run would.
    val completion = runningTaskRegistry.registerBatchJob(execution, Some(Future(Thread.sleep(200))), "")
    Await.result(completion, 10 seconds)

    // Asserted with no sleep in between: awaiting the returned future is the whole guarantee.
    inputFile.exists() shouldBe false
    archivedFile.exists() shouldBe true
    runningTaskRegistry.getRunningExecutions().contains("j5") shouldBe false

    org.apache.commons.io.FileUtils.deleteDirectory(FileUtils.getPath(sourceFolder).toFile)
    org.apache.commons.io.FileUtils.deleteDirectory(new File(IgnifyrConfig.engineConfig.archiveFolder))
  }

  "it" should "return an already completed future for a scheduled batch job with no mapping-task future" in {
    // Scheduled runs have no future to hang off; the scheduling module calls handleCompletedBatchJob itself.
    val execution = batchExecutionWithArchiving("j6", "e6", "test-batch-no-future", "input.csv")
    val completion = runningTaskRegistry.registerBatchJob(execution, None, "")
    completion.isCompleted shouldBe true
    runningTaskRegistry.getRunningExecutions().contains("j6") shouldBe true
  }

  /** A non-streaming execution whose single file source is archived once the job completes. */
  private def batchExecutionWithArchiving(
      jobId: String,
      executionId: String,
      sourceFolderPath: String,
      inputFileName: String
  ): FhirMappingJobExecution = {
    val sourceSettings =
      FileSystemSourceSettings(name = "test", sourceUri = "urn:test", dataFolderPath = sourceFolderPath)
    val mappingTask = FhirMappingTask(
      name = "m",
      mappingRef = "http://test/mappings/m",
      sourceBinding = Map("source" -> FileSystemSource(path = inputFileName, contentType = SourceContentTypes.CSV))
    )
    FhirMappingJobExecution(
      id = executionId,
      job = FhirMappingJob(
        id = jobId,
        sourceSettings = Map("source" -> sourceSettings),
        sinkSettings = FhirRepositorySinkSettings(fhirRepoUrl = "http://localhost/fhir"),
        mappings = Seq(mappingTask),
        dataProcessingSettings = DataProcessingSettings(archiveMode = ArchiveModes.ARCHIVE)
      ),
      mappingTasks = Seq(mappingTask)
    )
  }

  private def getTestInput(
      jobId: String,
      executionId: String,
      mappingTaskNames: Seq[String],
      isStream: Boolean = true
  ): (FhirMappingJobExecution, Seq[String], Future[StreamingQuery]) = {
    (
      FhirMappingJobExecution(
        id = executionId,
        job = FhirMappingJob(
          id = jobId,
          sourceSettings = Map("s" -> FileSystemSourceSettings("n", "s", "d", isStream)),
          sinkSettings = null,
          mappings = Seq.empty
        ),
        mappingTasks = mappingTaskNames.map(name => FhirMappingTask(name, s"http://${name}", Map.empty))
      ),
      mappingTaskNames,
      Future.apply(
        mock[StreamingQuery]
      )
    )
  }

  private def getMockSparkSession(): SparkSession = {
    val mockSparkSession: SparkSession = mock[SparkSession]
    when(mockSparkSession.sparkContext).thenReturn(mock[SparkContext])
  }
}
