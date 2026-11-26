package io.ignifyr.sink.fhir

import io.ignifyr.engine.Execution
import io.ignifyr.engine.model.FhirRepositorySinkSettings
import io.onfhir.client.OnFhirNetworkClient
import io.onfhir.client.model.IFhirRepositorySecuritySettings
import io.onfhir.client.util.FhirClientUtil

import java.util.LinkedHashMap

/** Executor-local clients: never capture a live HTTP client in a Spark task closure. */
private[fhir] object FhirClientCache {
  private val cache = new FhirClientCache(64)

  def get(settings: FhirRepositorySinkSettings): OnFhirNetworkClient = cache.get(settings)
}

/**
 * Reuses clients across partitions and jobs, isolating endpoints and credentials.
 * Creation is synchronized so concurrent first users cannot allocate duplicate clients.
 * The bounded LRU prevents retaining every historical endpoint/credential combination.
 * Endpoint wrappers share one transport owned by this cache, including after eviction.
 * Authentication remains on each wrapper; eviction never closes in-flight clients.
 */
private[fhir] final class FhirClientCache(maxEntries: Int) {
  require(maxEntries > 0, "Client cache capacity must be positive")

  private case class Key(url: String, security: Option[IFhirRepositorySecuritySettings])
  private val clients = new LinkedHashMap[Key, OnFhirNetworkClient](16, 0.75f, true)
  private lazy val transportOwner = OnFhirNetworkClient("http://localhost")(Execution.actorSystem.dispatcher)

  def get(settings: FhirRepositorySinkSettings): OnFhirNetworkClient = synchronized {
    val key = Key(settings.fhirRepoUrl, settings.securitySettings)
    val existing = clients.get(key)
    if (existing != null) existing
    else {
      val client = FhirClientUtil.configureSecurity(transportOwner.forServer(settings.fhirRepoUrl), settings.securitySettings)
      clients.put(key, client)
      if (clients.size() > maxEntries) {
        val oldest = clients.keySet().iterator()
        oldest.next()
        oldest.remove()
      }
      client
    }
  }
}
