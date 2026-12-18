package io.ignifyr.format.cda

import org.json4s._
import org.json4s.jackson.JsonMethods
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.io.StringReader
import java.time.ZoneId

/**
 * The conversion rules of [[CdaDocumentConverter]] on small hand-written documents, without Spark. The same rules on an
 * HL7 example document are tested through the reader in [[CdaSourceFormatTest]].
 */
class CdaDocumentConverterTest extends AnyFlatSpec with Matchers {

  private val Namespaces =
    """xmlns="urn:hl7-org:v3" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xmlns:sdtc="urn:hl7-org:sdtc""""

  private def document(body: String, options: CdaDocumentConverter.Options = CdaDocumentConverter.Options()): JObject =
    CdaDocumentConverter.toJObject(
      new StringReader(s"""<?xml version="1.0"?><ClinicalDocument $Namespaces>$body</ClinicalDocument>"""),
      "test.xml",
      options
    )

  /** The strings at a dot-separated path, through every array on the way (as FHIRPath navigates) */
  private def strings(json: JValue, path: String): Seq[String] =
    path
      .split('.')
      .foldLeft(Seq(json)) { (values, name) =>
        values.flatMap(_ \ name match {
          case JArray(items) => items
          case JNothing => Nil
          case value => Seq(value)
        })
      }
      .collect { case JString(s) => s }

  "The CDA converter" should "make attributes strings and child elements arrays" in {
    val doc = document("""<id root="1.2.3" extension="X"/><title>T</title>""")
    doc \ "id" shouldBe JArray(List(JObject("root" -> JString("1.2.3"), "extension" -> JString("X"))))
    doc \ "title" shouldBe JArray(List(JObject("xmlText" -> JString("T"))))
  }

  it should "keep repeated elements in document order" in {
    val doc = document("""<name><given>A</given><given>B</given><family>F</family></name>""")
    strings(doc, "name.given.xmlText") shouldBe Seq("A", "B")
  }

  it should "give the document the file it came from" in {
    document("") \ "_file" shouldBe JString("test.xml")
  }

  it should "normalise the whitespace of text, but remove it from base64 content" in {
    val doc = document(
      """<title>  Summary
        |   of chart </title><text representation="B64">QUJD
        |  REVG</text>""".stripMargin
    )
    strings(doc, "title.xmlText") shouldBe Seq("Summary of chart")
    strings(doc, "text.xmlText") shouldBe Seq("QUJDREVG")
  }

  it should "give xsi:type as xsiType, without its namespace prefix" in {
    val doc = document("""<value xsi:type="CD" code="1"/><code xsi:type="voc:CE" code="2"/>""")
    strings(doc, "value.xsiType") shouldBe Seq("CD")
    strings(doc, "code.xsiType") shouldBe Seq("CE")
  }

  it should "name sdtc elements and attributes by their namespace, whatever its prefix" in {
    val doc = document(
      """<sdtc:raceCode code="2106-3"/><ext:deceasedInd xmlns:ext="urn:hl7-org:sdtc" value="false"/><code sdtc:valueSet="1.2"/>"""
    )
    strings(doc, "sdtcRaceCode.code") shouldBe Seq("2106-3")
    strings(doc, "sdtcDeceasedInd.value") shouldBe Seq("false")
    strings(doc, "code.sdtcValueSet") shouldBe Seq("1.2")
  }

  it should "drop the elements of other namespaces and xsi:schemaLocation" in {
    val doc = CdaDocumentConverter.toJObject(
      new StringReader(
        s"""<ClinicalDocument $Namespaces xmlns:x="urn:other" xsi:schemaLocation="urn:hl7-org:v3 CDA.xsd">
           |<x:custom>c</x:custom><title>T</title></ClinicalDocument>""".stripMargin
      ),
      "test.xml",
      CdaDocumentConverter.Options()
    )
    doc.obj.map(_._1) should contain theSameElementsAs Seq("title", "_file")
  }

  it should "give every narrative element all the text it contains" in {
    val doc = document(
      """<component><structuredBody><component><section><text>
        |<table><tbody><tr ID="r1"><td ID="c1">Systolic <content ID="s1">120</content>/<content>80</content> mm[Hg]</td><td>Pulse</td></tr></tbody></table>
        |<paragraph>Line one<br/>line two</paragraph>
        |</text></section></component></structuredBody></component>""".stripMargin
    )
    val text = "component.structuredBody.component.section.text"
    strings(doc, s"$text.table.tbody.tr.xmlText") shouldBe Seq("Systolic 120/80 mm[Hg] Pulse")
    strings(doc, s"$text.table.tbody.tr.td.xmlText") shouldBe Seq("Systolic 120/80 mm[Hg]", "Pulse")
    strings(doc, s"$text.table.tbody.tr.td.content.ID") shouldBe Seq("s1")
    strings(doc, s"$text.paragraph.xmlText") shouldBe Seq("Line one line two")
    strings(doc, s"$text.xmlText") shouldBe Seq("Systolic 120/80 mm[Hg] Pulse Line one line two")
  }

  it should "resolve a reference to the text of the narrative element with that ID" in {
    val doc = document(
      """<component><structuredBody><component><section>
        |<text><content ID="a1">Penicillin <sub>G</sub></content></text>
        |<entry><observation><text><reference value="#a1"/></text>
        |<value><originalText>Rash<reference value="#missing"/></originalText></value></observation></entry>
        |</section></component></structuredBody></component>""".stripMargin
    )
    val observation = "component.structuredBody.component.section.entry.observation"
    strings(doc, s"$observation.text.reference._text") shouldBe Seq("Penicillin G")
    strings(doc, s"$observation.value.originalText.xmlText") shouldBe Seq("Rash")
    strings(doc, s"$observation.value.originalText.reference.value") shouldBe Seq("#missing")
    strings(doc, s"$observation.value.originalText.reference._text") shouldBe empty
  }

  it should "give TS-typed values as FHIR dates and times" in {
    val doc = document(
      """<effectiveTime value="20141015103026-0500"/>
        |<entry><act><effectiveTime><low value="20141003"/><high value="201410"/></effectiveTime></act></entry>
        |<entry><observation><value xsi:type="IVL_PQ"><low value="4.5" unit="10*3/uL"/></value>
        |<value xsi:type="TS" value="2014"/></observation></entry>
        |<versionNumber value="1"/>""".stripMargin
    )
    strings(doc, "effectiveTime._fhirDateTime") shouldBe Seq("2014-10-15T10:30:26-05:00")
    strings(doc, "entry.act.effectiveTime.low._fhirDateTime") shouldBe Seq("2014-10-03")
    strings(doc, "entry.act.effectiveTime.high._fhirDateTime") shouldBe Seq("2014-10")
    strings(doc, "entry.observation.value.low._fhirDateTime") shouldBe empty // a quantity's interval
    strings(doc, "entry.observation.value._fhirDateTime") shouldBe Seq("2014")
    strings(doc, "versionNumber._fhirDateTime") shouldBe empty
  }

  it should "use the given zone for a time without an offset, and give its date without one" in {
    val body = """<effectiveTime value="201410151030"/>"""
    strings(document(body), "effectiveTime._fhirDateTime") shouldBe Seq("2014-10-15")
    val newYork = CdaDocumentConverter.Options(Some(ZoneId.of("America/New_York")))
    strings(document(body, newYork), "effectiveTime._fhirDateTime") shouldBe Seq("2014-10-15T10:30:00-04:00")
  }

  it should "refuse a document that is not CDA" in {
    val e = the[CdaConversionException] thrownBy CdaDocumentConverter.toJObject(
      new StringReader("""<Patient xmlns="http://hl7.org/fhir"/>"""),
      "patient.xml",
      CdaDocumentConverter.Options()
    )
    e.getMessage should include("patient.xml is not a CDA document")
  }

  it should "refuse a document that is not well-formed, naming the file" in {
    val e = the[CdaConversionException] thrownBy CdaDocumentConverter.toJObject(
      new StringReader(s"""<ClinicalDocument $Namespaces><title>T</ClinicalDocument>"""),
      "broken.xml",
      CdaDocumentConverter.Options()
    )
    e.getMessage should include("broken.xml is not well-formed XML")
  }

  it should "not read a DTD or resolve external entities" in {
    val xxe =
      s"""<?xml version="1.0"?><!DOCTYPE ClinicalDocument [<!ENTITY x SYSTEM "file:///etc/hosts">]>
         |<ClinicalDocument $Namespaces><title>&x;</title></ClinicalDocument>""".stripMargin
    a[CdaConversionException] should be thrownBy CdaDocumentConverter.toJObject(
      new StringReader(xxe),
      "xxe.xml",
      CdaDocumentConverter.Options()
    )
  }

  it should "refuse an element with an attribute and a child element of the same name" in {
    val e = the[CdaConversionException] thrownBy document("""<observation value="1"><value/></observation>""")
    e.getMessage should include("element 'observation' has both an attribute and a child element named 'value'")
  }

  it should "write compact JSON" in {
    val json = CdaDocumentConverter.toJson(
      new StringReader(s"""<ClinicalDocument $Namespaces><title>T</title></ClinicalDocument>"""),
      "t.xml",
      CdaDocumentConverter.Options()
    )
    JsonMethods.parse(json) shouldBe JObject(
      "title" -> JArray(List(JObject("xmlText" -> JString("T")))),
      "_file" -> JString("t.xml")
    )
  }
}
