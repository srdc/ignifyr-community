package io.ignifyr.engine.mapping

import io.onfhir.definitions.common.model.Json4sSupport.formats
import org.json4s.JsonAST.{JObject, JValue}
import org.json4s.JsonDSL._
import org.json4s.jackson.Serialization

/**
 * One input of a mapping, as the mapping expressions see it: the row of the main source, plus the rows of the other
 * sources joined to it, and the input validation errors found on any of them.
 *
 * It is what [[MappingTaskExecutor]] builds from each row of the source DataFrame (see
 * [[MappingTaskExecutor.toMappingInput]]) and maps with [[MappingTaskExecutor.executeMappingOnInput]]. Keeping the two
 * steps apart lets a caller collect a sample of inputs once and map them again and again without Spark (e.g. a live
 * preview re-running an edited mapping) with the very same semantics as a mapping job.
 *
 * @param mainSource       The row of the main source, without the fields the engine appends to it
 * @param otherSources     The rows of the other sources joined to the main one, by source alias: a single object when one
 *                         row joined, an array when several did, absent when none did. They are given to the mapping
 *                         expressions as context variables named after the alias. Empty for a single-source mapping.
 * @param validationErrors The input validation errors of the main and the other sources' rows. When there is any, the
 *                         input is not mapped and an INVALID_INPUT error is reported instead.
 */
final case class MappingInput(
    mainSource: JObject,
    otherSources: Map[String, JValue] = Map.empty,
    validationErrors: Seq[String] = Seq.empty
) {

  /**
   * The input as the results of mapping it carry it (see [[io.ignifyr.engine.model.FhirMappingResult.source]]): the
   * main source's row under "mainSource" and the other sources' rows under their aliases.
   */
  def serialized: String = Serialization.write(JObject("mainSource" -> mainSource) ~ otherSources)
}
