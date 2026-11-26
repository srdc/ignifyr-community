package io.ignifyr.sink.fhir

import io.ignifyr.engine.model.FhirRepositorySinkSettings
import io.onfhir.client.OnFhirNetworkClient
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.lang.ref.WeakReference
import java.lang.management.ManagementFactory
import scala.jdk.CollectionConverters._
import scala.sys.process._

/** Checks wrapper eviction without allocating another transport at the cache boundary. */
class FhirClientCacheCapacityTest extends AnyFlatSpec with Matchers {
  private def snapshot(label: String): Unit = sys.env.get("IGNIFYR_SOCKET_SNAPSHOT_SCRIPT").foreach { script =>
    val result = Seq("powershell.exe", "-NoProfile", "-File", script,
      "-TestProcessId", ProcessHandle.current().pid().toString, "-Label", label).!
    require(result == 0, s"Socket snapshot failed: $label")
  }

  private def selectors: Int = Thread.getAllStackTraces.keySet.asScala
    .count(t => t.isAlive && t.getName.matches("^HttpClient-\\d+-SelectorManager$"))

  private def gcCount: Long = ManagementFactory.getGarbageCollectorMXBeans.asScala
    .map(_.getCollectionCount).filter(_ >= 0).sum

  private def exercise(endpointCount: Int): Seq[Int] = {
    val cache = new FhirClientCache(64)
    // Weak references let us compare identities without preventing normal client collection.
    val previous = scala.collection.mutable.Map.empty[Int, WeakReference[OnFhirNetworkClient]]
    snapshot(s"capacity-$endpointCount-baseline")
    (1 to 3).map { round =>
      val beforeSelectors = selectors
      val beforeGc = gcCount
      var created = 0
      (1 to endpointCount).foreach { index =>
        // No HTTP requests: construction alone allocates the selector resources of interest.
        val client = cache.get(FhirRepositorySinkSettings(s"http://127.0.0.1:1/capacity/$index"))
        if (!previous.get(index).exists(ref => ref.get() eq client)) created += 1
        previous.update(index, new WeakReference(client))
      }
      info(s"Capacity $endpointCount round $round: newClients=$created, selectorsBefore=$beforeSelectors, " +
        s"selectorsAfter=$selectors, gcCollections=${gcCount - beforeGc}")
      withClue("Endpoint wrapper churn must not allocate a transport per wrapper: ") {
        (selectors - beforeSelectors) should be <= (if (round == 1) 1 else 0)
      }
      snapshot(s"capacity-$endpointCount-round-$round")
      created
    }
  }

  "A 64-entry client cache" should "reuse all clients when cycling through 64 endpoints" in {
    exercise(64) shouldBe Seq(64, 0, 0)
  }

  it should "reuse the transport despite wrapper churn across 65 endpoints" in {
    // Current limitation: the next requested entry is always the one just evicted.
    exercise(65) shouldBe Seq(65, 65, 65)
  }
}
