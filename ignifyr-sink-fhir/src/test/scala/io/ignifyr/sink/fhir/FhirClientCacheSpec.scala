package io.ignifyr.sink.fhir

import io.ignifyr.engine.model.FhirRepositorySinkSettings
import io.onfhir.client.model.BasicAuthenticationSettings
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.jdk.CollectionConverters._

class FhirClientCacheSpec extends AnyFlatSpec with Matchers {

  private val settings = FhirRepositorySinkSettings("http://127.0.0.1:1/cache-test")

  private def liveSelectorThreads: Set[String] =
    Thread.getAllStackTraces.keySet.asScala
      .filter(t => t.isAlive && t.getName.matches("^HttpClient-\\d+-SelectorManager$"))
      .map(_.getName)
      .toSet

  "FhirClientCache" should "give concurrent callers with equivalent settings one client" in {
    implicit val ec: ExecutionContext = ExecutionContext.global
    val cache = new FhirClientCache(4)
    val before = liveSelectorThreads
    val clients = Await.result(Future.sequence((1 to 40).map(_ => Future(cache.get(settings.copy())))), 10.seconds)
    clients.foreach(client => (client eq clients.head) shouldBe true)
    (liveSelectorThreads -- before).size should be <= 1
    // returnMinimal shapes the batch request, not the client's connection or authentication.
    (cache.get(settings.copy(returnMinimal = false)) eq clients.head) shouldBe true
  }

  it should "keep different endpoints and credentials on different clients" in {
    val cache = new FhirClientCache(8)
    val anonymous = cache.get(settings)
    val authenticated = settings.copy(securitySettings = Some(BasicAuthenticationSettings("test-user", "test-secret")))
    val first = cache.get(authenticated)
    (first eq anonymous) shouldBe false
    (cache.get(authenticated.copy()) eq first) shouldBe true
    (cache.get(authenticated.copy(fhirRepoUrl = "http://127.0.0.1:1/other")) eq first) shouldBe false
    val changed = authenticated.copy(securitySettings = Some(BasicAuthenticationSettings("test-user", "changed")))
    (cache.get(changed) eq first) shouldBe false
  }

  it should "evict the least recently used entry and keep recently used ones" in {
    val cache = new FhirClientCache(2)
    val secondSettings = settings.copy(fhirRepoUrl = "http://127.0.0.1:1/second")
    val first = cache.get(settings)
    val second = cache.get(secondSettings)
    (cache.get(settings) eq first) shouldBe true
    cache.get(settings.copy(fhirRepoUrl = "http://127.0.0.1:1/third"))
    (cache.get(settings) eq first) shouldBe true
    (cache.get(secondSettings) eq second) shouldBe false
  }

  it should "create one HttpClient per cached target and none when the target is requested again" in {
    val cache = new FhirClientCache(16)
    val targets = (1 to 10).map(i => settings.copy(fhirRepoUrl = s"http://127.0.0.1:1/ep-$i"))
    val before = liveSelectorThreads
    targets.foreach(cache.get)
    val afterFirstUse = liveSelectorThreads
    (afterFirstUse -- before).size should be <= targets.size
    (1 to 3).foreach(_ => targets.foreach(cache.get))
    (liveSelectorThreads -- afterFirstUse) shouldBe empty
  }
}
