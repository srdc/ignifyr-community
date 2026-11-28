package io.ignifyr.sink.fhir

import io.ignifyr.engine.Execution
import io.ignifyr.engine.model.FhirRepositorySinkSettings
import io.onfhir.client.OnFhirNetworkClient
import io.onfhir.client.model.IFhirRepositorySecuritySettings
import io.onfhir.client.util.FhirClientUtil

import java.util.LinkedHashMap

/** Executor-local clients: never capture a live HTTP client in a Spark task closure. */
private[ignifyr] object FhirClientCache {
  private lazy val sharedTransportOwner =
    OnFhirNetworkClient("http://localhost")(Execution.actorSystem.dispatcher)

  private val cache = new FhirClientCache(64, sharedTransportOwner)

  private val executionCaches =
    scala.collection.mutable.Map.empty[String, FhirClientCache]

  private[fhir] def get(
                         executionId: String,
                         settings: FhirRepositorySinkSettings
                       ): OnFhirNetworkClient = synchronized {
    val executionCache = executionCaches.getOrElseUpdate(
      executionId,
      new FhirClientCache(64, sharedTransportOwner)
    )
    executionCache.get(settings)
  }

  private[ignifyr] def contains(
                                 executionId: String,
                                 settings: FhirRepositorySinkSettings
                               ): Boolean = synchronized {
    executionCaches.get(executionId).exists(_.contains(settings))
  }

  private[fhir] def clearExecution(executionId: String): Unit = synchronized {
    executionCaches.remove(executionId)
    ()
  }

  private[fhir] def get(settings: FhirRepositorySinkSettings): OnFhirNetworkClient =
    cache.get(settings)

  def contains(settings: FhirRepositorySinkSettings): Boolean =
    cache.contains(settings)

  private[fhir] def retain(settings: FhirRepositorySinkSettings, executionId: String): Unit =
    cache.retain(settings, executionId)

  private[fhir] def release(settings: FhirRepositorySinkSettings, executionId: String): Unit =
    cache.release(settings, executionId)
}

/**
 * Reuses clients across partitions and jobs, isolating endpoints and credentials.
 * Creation is synchronized so concurrent first users cannot allocate duplicate clients.
 * The bounded LRU prevents retaining every historical endpoint/credential combination.
 * Endpoint wrappers share one transport owned by this cache, including after eviction.
 * Authentication remains on each wrapper; eviction never closes in-flight clients.
 */

private[fhir] final class FhirClientCache(maxEntries: Int, createTransportOwner: => OnFhirNetworkClient = OnFhirNetworkClient("http://localhost")(Execution.actorSystem.dispatcher)) {
  require(maxEntries > 0, "Client cache capacity must be positive")

  private case class Key(url: String, security: Option[IFhirRepositorySecuritySettings])
  private val activeExecutions = scala.collection.mutable.Map.empty[Key, Set[String]]
  private val clients = new LinkedHashMap[Key, OnFhirNetworkClient](16, 0.75f, true)
  private lazy val transportOwner = createTransportOwner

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

  def contains(settings: FhirRepositorySinkSettings): Boolean = synchronized {
    clients.containsKey(Key(settings.fhirRepoUrl, settings.securitySettings))
  }

  def retain(settings: FhirRepositorySinkSettings, executionId: String): Unit = synchronized {
    val key = Key(settings.fhirRepoUrl, settings.securitySettings)
    val owners = activeExecutions.getOrElse(key, Set.empty[String])
    activeExecutions.update(key, owners + executionId)
  }

  def release(settings: FhirRepositorySinkSettings, executionId: String): Unit = synchronized {
    val key = Key(settings.fhirRepoUrl, settings.securitySettings)

    activeExecutions.get(key).filter(_.contains(executionId)).foreach { owners =>
      val remaining = owners - executionId
      if (remaining.isEmpty) {
        activeExecutions.remove(key)
        clients.remove(key)
      } else {
        activeExecutions.update(key, remaining)
      }
    }
  }

}
