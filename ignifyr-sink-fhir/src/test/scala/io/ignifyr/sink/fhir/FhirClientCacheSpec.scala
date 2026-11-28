package io.ignifyr.sink.fhir

import io.ignifyr.engine.model.FhirRepositorySinkSettings
import io.onfhir.client.model.BasicAuthenticationSettings
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration._

class FhirClientCacheSpec extends AnyFlatSpec with Matchers {
  private val settings = FhirRepositorySinkSettings("http://127.0.0.1:1/cache-test")

  "FhirClientCache" should "allocate one client for concurrent callers with equivalent connection settings" in {
    implicit val ec: ExecutionContext = ExecutionContext.global
    val cache = new FhirClientCache(4)
    val clients = Await.result(Future.sequence((1 to 40).map { _ =>
      Future(cache.get(settings.copy()))
    }), 10.seconds)
    clients.foreach(client => (client eq clients.head) shouldBe true)
    // returnMinimal affects the batch request, not the client's connection or authentication.
    (cache.get(settings.copy(returnMinimal = false)) eq clients.head) shouldBe true
  }

  it should "isolate different endpoints and credentials" in {
    val cache = new FhirClientCache(8)
    val anonymous = cache.get(settings)
    val authenticated = settings.copy(securitySettings = Some(BasicAuthenticationSettings("test-user", "test-secret")))
    val first = cache.get(authenticated)
    (first eq anonymous) shouldBe false
    (cache.get(authenticated.copy()) eq first) shouldBe true
    (cache.get(authenticated.copy(fhirRepoUrl = "http://127.0.0.1:1/other")) eq first) shouldBe false
    val changed = authenticated.copy(securitySettings = Some(BasicAuthenticationSettings("test-user", "changed-secret")))
    (cache.get(changed) eq first) shouldBe false
  }

  it should "evict the least recently used entry while keeping recently used clients" in {
    val cache = new FhirClientCache(2)
    val secondSettings = settings.copy(fhirRepoUrl = "http://127.0.0.1:1/second")
    val first = cache.get(settings)
    val second = cache.get(secondSettings)
    (cache.get(settings) eq first) shouldBe true
    cache.get(settings.copy(fhirRepoUrl = "http://127.0.0.1:1/third"))
    (cache.get(settings) eq first) shouldBe true
    (cache.get(secondSettings) eq second) shouldBe false
  }

  it should "keep a shared client until its last execution finishes" in {
    val cache = new FhirClientCache(64)

    cache.retain(settings, "execution-A")
    val firstClient = cache.get(settings)
    cache.retain(settings, "execution-B")

    cache.release(settings, "execution-A")
    cache.contains(settings) shouldBe true
    (cache.get(settings) eq firstClient) shouldBe true

    cache.release(settings, "execution-B")
    cache.contains(settings) shouldBe false
  }

  it should "clear only the completed execution's client cache" in {
    val executionA = java.util.UUID.randomUUID().toString
    val executionB = java.util.UUID.randomUUID().toString
    val secondTarget = settings.copy(fhirRepoUrl = settings.fhirRepoUrl + "/other")

    try {
      val clientA = FhirClientCache.get(executionA, settings)
      FhirClientCache.get(executionA, secondTarget)
      val clientB = FhirClientCache.get(executionB, settings)

      (FhirClientCache.get(executionA, settings) eq clientA) shouldBe true
      (clientA eq clientB) shouldBe false
      FhirClientCache.contains(executionA, secondTarget) shouldBe true

      FhirClientCache.clearExecution(executionA)

      FhirClientCache.contains(executionA, settings) shouldBe false
      FhirClientCache.contains(executionA, secondTarget) shouldBe false
      (FhirClientCache.get(executionB, settings) eq clientB) shouldBe true
    } finally {
      FhirClientCache.clearExecution(executionA)
      FhirClientCache.clearExecution(executionB)
    }
  }
}
