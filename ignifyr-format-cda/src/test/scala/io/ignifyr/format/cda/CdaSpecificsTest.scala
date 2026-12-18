package io.ignifyr.format.cda

import org.json4s.JsonAST.JObject
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/**
 * The CDA specifics a mapping must handle, each on HL7 example documents (`cda/hl7/CCD1.xml` and `CCD2.xml`), read
 * and queried as a mapping job does ([[CdaTestSupport]]): null flavors, templates, narrative references, times and
 * intervals, translations and negation. The expressions are those a mapping author writes; the usage page in the README
 * quotes several of them.
 */
class CdaSpecificsTest extends AnyFlatSpec with Matchers with CdaTestSupport {

  private lazy val ccd1: JObject = hl7Document("CCD1.xml")
  private lazy val ccd2: JObject = hl7Document("CCD2.xml")

  private val Sections = "component.structuredBody.component.section"

  private def strings(on: JObject, expression: String): Seq[String] = fhirPath.evaluateString(expression, on)
  private def count(on: JObject, expression: String): Int = fhirPath.evaluate(expression, on).size

  // ---- nullFlavor ----------------------------------------------------------------------------------------------

  "A nullFlavor" should "be readable on a section, an entry's element and a header element" in {
    strings(ccd2, s"$Sections.where(nullFlavor = 'NI').title.xmlText") shouldBe Seq("MEDICATIONS", "PROBLEMS")
    strings(ccd2, s"$Sections.where(nullFlavor.empty()).title.xmlText") should have size 5
    // the allergy observation's onset is not applicable: the element is there, with no value
    val onset = s"$Sections.entry.act.entryRelationship.observation.effectiveTime.low"
    strings(ccd2, s"$onset.nullFlavor") shouldBe Seq("NA")
    strings(ccd2, s"$onset.value") shouldBe empty
    strings(ccd2, s"$onset._fhirDateTime") shouldBe empty
    // an author's id
    strings(ccd2, "author.assignedAuthor.id.where(nullFlavor = 'NI').nullFlavor") shouldBe Seq("NI")
  }

  it should "mark a value that is present but unknown, so a mapping can leave it out" in {
    // the pending lab result: a PQ value without a quantity
    val result =
      s"$Sections.where(templateId.root = '2.16.840.1.113883.10.20.22.2.3.1').entry.organizer.component.observation"
    strings(ccd2, s"$result.value.xsiType") shouldBe Seq("PQ")
    strings(ccd2, s"$result.value.nullFlavor") shouldBe Seq("NA")
    count(ccd2, s"$result.value.where(nullFlavor.empty())") shouldBe 0
    // a supply order whose end is unknown
    val supply = s"$Sections.entry.substanceAdministration.entryRelationship.supply.effectiveTime"
    strings(ccd1, s"$supply.high.nullFlavor") should contain("UNK")
    strings(ccd1, s"$supply.where(high.nullFlavor = 'UNK').low._fhirDateTime") should contain("2007-01-03")
  }

  // ---- templateId ------------------------------------------------------------------------------------------------

  "A templateId" should "select sections by root" in {
    strings(ccd1, s"$Sections.where(templateId.root = '2.16.840.1.113883.10.20.22.2.6.1').title.xmlText") shouldBe
      Seq("ALLERGIES AND ADVERSE REACTIONS")
    strings(ccd1, s"$Sections.where(templateId.root = '2.16.840.1.113883.10.20.22.2.1.1').title.xmlText") shouldBe
      Seq("MEDICATIONS")
  }

  it should "select sections by root and extension together" in {
    val allergies = "root = '2.16.840.1.113883.10.20.22.2.6.1'"
    strings(ccd1, s"$Sections.where(templateId.exists($allergies and extension = '2014-06-09')).title.xmlText") shouldBe
      Seq("ALLERGIES AND ADVERSE REACTIONS")
    // these HL7 examples carry the 2014-06-09 (C-CDA 2.0) versions, not R2.1's 2015-08-01
    strings(ccd1, s"$Sections.where(templateId.exists($allergies and extension = '2015-08-01')).title.xmlText") shouldBe
      empty
  }

  it should "select entries by root, at any depth" in {
    count(ccd1, s"$Sections.entry.act.where(templateId.root = '2.16.840.1.113883.10.20.22.4.30')") shouldBe 2
    // the section first, then its entries
    count(
      ccd1,
      s"$Sections.where(templateId.root = '2.16.840.1.113883.10.20.22.2.6.1').entry.act" +
        ".where(templateId.root = '2.16.840.1.113883.10.20.22.4.30')"
    ) shouldBe 2
    strings(
      ccd1,
      s"$Sections.entry.act.entryRelationship.observation.where(templateId.root = '2.16.840.1.113883.10.20.22.4.7')" +
        ".participant.participantRole.playingEntity.code.displayName"
    ) shouldBe Seq("Penicillin", "codeine")
    strings(
      ccd1,
      s"$Sections.entry.substanceAdministration.where(templateId.root = '2.16.840.1.113883.10.20.22.4.16')" +
        ".consumable.manufacturedProduct.manufacturedMaterial.code.code"
    ) shouldBe Seq("573621", "197380")
    // wherever the template is
    count(ccd1, "descendants().where(templateId.root = '2.16.840.1.113883.10.20.22.4.16')") shouldBe 2
  }

  // ---- narrative references --------------------------------------------------------------------------------------

  "A narrative reference" should "resolve to the text of the narrative element it points to" in {
    val vitals = s"$Sections.where(templateId.root = '2.16.840.1.113883.10.20.22.2.4.1').entry.organizer.component"
    strings(ccd2, s"$vitals.observation.where(code.code = '8480-6').text.reference.value") shouldBe Seq("#SystolicBP_1")
    strings(ccd2, s"$vitals.observation.where(code.code = '8480-6').text.reference._text") shouldBe Seq("120")
    strings(ccd2, s"$vitals.observation.where(code.code = '8462-4').text.reference._text") shouldBe Seq("80")
    // the reaction observations of the allergies
    strings(
      ccd1,
      s"$Sections.entry.act.entryRelationship.observation.entryRelationship.observation" +
        ".where(templateId.root = '2.16.840.1.113883.10.20.22.4.9').text.reference._text"
    ) shouldBe Seq("Nausea", "Wheezing")
  }

  it should "resolve a code's original text" in {
    val procedures = s"$Sections.where(templateId.root = '2.16.840.1.113883.10.20.22.2.7.1').entry"
    strings(ccd2, s"$procedures.procedure.code.originalText.reference._text") shouldBe Seq("Laparoscopic appendectomy")
    // the original text may also have text of its own
    strings(ccd2, s"$procedures.procedure.code.originalText.xmlText") shouldBe Seq("Laparoscopic appendectomy")
  }

  it should "give no text for a reference to a missing or an empty narrative element" in {
    // HL7's CCD 1 points at #allergytype1, which no element of the document carries
    strings(ccd1, "descendants().where(value = '#allergytype1')._text") shouldBe empty
    strings(ccd1, "descendants().where(value = '#allergytype1').value") should not be empty
    // and at #immunSect, an empty <content/>
    strings(ccd1, "descendants().where(value = '#immunSect')._text") shouldBe empty
  }

  // ---- times and intervals ---------------------------------------------------------------------------------------

  "A TS value" should "keep its precision as a FHIR date or dateTime" in {
    strings(ccd2, "recordTarget.patientRole.patient.birthTime._fhirDateTime") shouldBe Seq("1950-12-19")
    strings(ccd2, "effectiveTime._fhirDateTime") shouldBe Seq("2014-10-15T10:30:26-05:00")
    // a year and month
    strings(
      ccd1,
      s"$Sections.entry.substanceAdministration.where(effectiveTime.value = '199911').effectiveTime._fhirDateTime"
    ) shouldBe Seq("1999-11")
    // minutes, completed to seconds
    strings(ccd1, "descendants().where(value = '200803190830-0800')._fhirDateTime").distinct shouldBe
      Seq("2008-03-19T08:30:00-08:00")
  }

  it should "keep its own time zone, whatever the timeZone option" in {
    val tokyo = hl7Document("CCD2.xml", Map(CdaSourceFormat.TimeZoneOption -> "Asia/Tokyo"))
    strings(tokyo, "effectiveTime._fhirDateTime") shouldBe Seq("2014-10-15T10:30:26-05:00")
    strings(tokyo, "effectiveTime.value") shouldBe Seq("20141015103026-0500")
  }

  "An interval" should "give its low and high" in {
    val procedure = s"$Sections.entry.procedure"
    strings(ccd2, s"$procedure.effectiveTime.xsiType") shouldBe Seq("IVL_TS")
    strings(ccd2, s"$procedure.effectiveTime.low._fhirDateTime") shouldBe Seq("2014-10-02T10:30:26-05:00")
    strings(ccd2, s"$procedure.effectiveTime.high._fhirDateTime") shouldBe Seq("2014-10-02T12:42:45-05:00")
  }

  it should "be told apart from a medication's frequency" in {
    val medications =
      s"$Sections.entry.substanceAdministration.where(templateId.root = '2.16.840.1.113883.10.20.22.4.16')"
    strings(ccd1, s"$medications.effectiveTime.where(xsiType = 'IVL_TS').low._fhirDateTime") shouldBe
      Seq("2011-01-03", "2012-03-18")
    strings(ccd1, s"$medications.effectiveTime.where(xsiType = 'IVL_TS').high") shouldBe empty
    strings(ccd1, s"$medications.effectiveTime.where(xsiType = 'PIVL_TS').period.value") shouldBe Seq("6", "12")
    strings(ccd1, s"$medications.effectiveTime.where(xsiType = 'PIVL_TS').period.unit") shouldBe Seq("h", "h")
    strings(ccd1, s"$medications.effectiveTime.where(xsiType = 'PIVL_TS')._fhirDateTime") shouldBe empty
  }

  // ---- translations ----------------------------------------------------------------------------------------------

  "A code's translations" should "be read next to the main code" in {
    val code = s"$Sections.entry.procedure.code"
    strings(ccd2, s"$code.code") shouldBe Seq("6025007")
    strings(ccd2, s"$code.translation.codeSystemName") shouldBe Seq("CPT", "ICD-10-PCS", "ICD-9-CM")
    strings(ccd2, s"$code.translation.where(codeSystem = '2.16.840.1.113883.6.12').code") shouldBe Seq("44970")
    // the main code and its translations as one list, e.g. for the codings of a CodeableConcept
    strings(ccd2, s"($code | $code.translation).code") shouldBe Seq("6025007", "44970", "0DTJ4ZZ", "47.01")
  }

  it should "be read when a translation has only an original text" in {
    val value = "descendants().where(code.code = '6690-2').value"
    strings(ccd1, s"$value.value") shouldBe Seq("6.7")
    strings(ccd1, s"$value.translation.originalText.xmlText") shouldBe Seq("6.7 billion per liter")
    strings(ccd1, s"$value.translation.code") shouldBe empty
  }

  // ---- negationInd -----------------------------------------------------------------------------------------------

  "A negationInd" should "negate an observation" in {
    val allergy = s"$Sections.entry.act.entryRelationship.observation"
    strings(ccd2, s"$allergy.negationInd") shouldBe Seq("true")
    strings(ccd2, s"$allergy.where(negationInd = 'true').value.displayName") shouldBe Seq(
      "Allergy to substance (disorder)"
    )
  }

  it should "tell given from refused immunizations, and be absent where not stated" in {
    val immunizations =
      s"$Sections.where(templateId.root = '2.16.840.1.113883.10.20.22.2.2.1').entry.substanceAdministration"
    strings(ccd1, s"$immunizations.negationInd") shouldBe Seq("false", "true", "false", "true", "false")
    strings(ccd1, s"$immunizations.select(iif(negationInd = 'true', 'not-done', 'completed'))") shouldBe
      Seq("completed", "not-done", "completed", "not-done", "completed")
    val medications =
      s"$Sections.entry.substanceAdministration.where(templateId.root = '2.16.840.1.113883.10.20.22.4.16')"
    count(ccd1, s"$medications.where(negationInd.empty())") shouldBe 2
  }
}
