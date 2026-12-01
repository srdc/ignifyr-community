package io.ignifyr.sink.fhir

import io.ignifyr.engine.Execution
import io.ignifyr.engine.model.FhirRepositorySinkSettings
import io.onfhir.client.OnFhirNetworkClient
import io.onfhir.client.model.IFhirRepositorySecuritySettings

import java.util.LinkedHashMap

/**
 * The JVM-wide FHIR client cache used by the FHIR sink and the FHIR-server-backed terminology and identity
 * services.
 *
 * Since onfhir-libs 4.0 every `OnFhirNetworkClient` owns a `java.net.http.HttpClient`, which cannot be closed on
 * Java 11 and holds a selector thread (and, on Windows before Java 16, a loopback TCP pair) until it is garbage
 * collected. Creating one per Spark partition therefore leaked thousands of them per run. Reusing one client per
 * FHIR repository URL and security settings bounds them to the few distinct targets a deployment uses. A client is
 * safe for concurrent use, so partitions still send their requests in parallel.
 *
 * Used inside Spark tasks: it is an object, so it is initialized per JVM and never captured in a task closure.
 */
private[fhir] object FhirClientCache {

  private val cache = new FhirClientCache(64)

  /** The client for the settings' FHIR repository URL and security settings. */
  def get(settings: FhirRepositorySinkSettings): OnFhirNetworkClient = cache.get(settings)
}

/**
 * A bounded LRU of clients keyed by FHIR repository URL and security settings. Settings that only affect the
 * requests (e.g. `returnMinimal`) are not part of the key. The bound caps the number of live HTTP clients;
 * an evicted client keeps working for whoever still holds it and is released when garbage collected.
 *
 * @param maxEntries   the number of distinct URL and security combinations kept
 * @param createClient builds the client for settings that are not cached yet
 */
private[fhir] final class FhirClientCache(
    maxEntries: Int,
    createClient: FhirRepositorySinkSettings => OnFhirNetworkClient = settings =>
      settings.createOnFhirClient(Execution.actorSystem.dispatcher)
) {
  require(maxEntries > 0, "Client cache capacity must be positive")

  private case class Key(url: String, security: Option[IFhirRepositorySecuritySettings])

  // Access-ordered, so iteration starts at the least recently used entry.
  private val clients = new LinkedHashMap[Key, OnFhirNetworkClient](16, 0.75f, true)

  def get(settings: FhirRepositorySinkSettings): OnFhirNetworkClient = synchronized {
    val key = Key(settings.fhirRepoUrl, settings.securitySettings)
    Option(clients.get(key)).getOrElse {
      val client = createClient(settings)
      clients.put(key, client)
      if (clients.size() > maxEntries) {
        val leastRecentlyUsed = clients.keySet().iterator()
        leastRecentlyUsed.next()
        leastRecentlyUsed.remove()
      }
      client
    }
  }
}
