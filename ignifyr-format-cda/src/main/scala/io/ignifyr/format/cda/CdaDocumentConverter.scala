package io.ignifyr.format.cda

import com.typesafe.scalalogging.Logger
import org.json4s.JsonAST.{JArray, JObject, JString, JValue}
import org.json4s.jackson.JsonMethods

import java.io.{InputStream, Reader}
import java.time.ZoneId
import javax.xml.stream.{XMLInputFactory, XMLStreamConstants, XMLStreamException, XMLStreamReader}
import scala.collection.mutable

/**
 * Converts one HL7 CDA R2 document (e.g. a C-CDA R2.1 CCD) into a JSON object that FHIRPath can navigate. The
 * property names are those of HL7's CDA logical models (`http://hl7.org/cda/stds/core/StructureDefinition/…`):
 *
 *  - a child element is a property named after its local name, whose value is **always an array** (FHIRPath treats one
 *    item and a collection alike, and a fixed shape keeps the Spark schema of many documents stable);
 *  - an attribute is a string property named after it (`root`, `code`, `nullFlavor`, `negationInd`, `ID`, …);
 *  - an element's text is `xmlText`, whitespace normalised (all whitespace removed when `representation="B64"`);
 *  - `xsi:type` is `xsiType`, the type's local name (`IVL_TS`, `CD`, `PQ`);
 *  - an element or attribute of the `urn:hl7-org:sdtc` namespace is `sdtc` + its capitalised name (`sdtcRaceCode`);
 *  - in a section's narrative (its `text`), every element's `xmlText` is all the text it contains, in order.
 *
 * Derived properties start with `_`, which no CDA name does: `_text` on a `reference` to `#id` (the text of the
 * narrative element with that `ID`; none when there is no such element or it holds no text), `_fhirDateTime` on a TS-typed element with a `value` (see [[CdaTime]]) and `_file`
 * on the document. Elements of any other namespace are dropped, with a warning. The rules are written down in
 * `docs/cda-design.md`.
 *
 * The parser is the JDK's own StAX implementation, with DTDs and external entities disabled.
 */
object CdaDocumentConverter {

  final val HL7_V3 = "urn:hl7-org:v3"
  final val SDTC = "urn:hl7-org:sdtc"
  final val XSI = "http://www.w3.org/2001/XMLSchema-instance"

  /** Property names the converter adds */
  final val XML_TEXT = "xmlText"
  final val XSI_TYPE = "xsiType"
  final val RESOLVED_TEXT = "_text"
  final val FHIR_DATE_TIME = "_fhirDateTime"
  final val FILE = "_file"

  /**
   * Options of the conversion.
   *
   * @param timeZone the zone of a TS value with a time but no offset, for its `_fhirDateTime`; without it such a value
   *                 gives its date only
   */
  case class Options(timeZone: Option[ZoneId] = None)

  /** xsi:type values that make an element a point in time or an interval of them */
  private val TsTypes = Set("TS", "IVL_TS", "IVXB_TS", "SXCM_TS", "PIVL_TS", "EIVL_TS")

  /** Elements typed TS or IVL_TS in CDA R2 without an xsi:type (as JSON property names) */
  private val TsElements = Set("effectiveTime", "time", "birthTime", "sdtcBirthTime", "sdtcDeceasedTime")

  /** The parts of an interval, TS-typed when their interval is */
  private val IntervalParts = Set("low", "high", "center")

  /** Narrative elements whose text runs on with the text around them, without a space */
  private val InlineNarrative = Set("content", "sub", "sup", "linkHtml", "footnoteRef")

  private val logger: Logger = Logger(getClass)

  private lazy val factory: XMLInputFactory = {
    val f = XMLInputFactory.newDefaultFactory() // the JDK's parser, whatever else is on the classpath
    f.setProperty(XMLInputFactory.SUPPORT_DTD, false)
    f.setProperty(XMLInputFactory.IS_SUPPORTING_EXTERNAL_ENTITIES, false)
    f.setProperty(XMLInputFactory.IS_NAMESPACE_AWARE, true)
    f.setProperty(XMLInputFactory.IS_COALESCING, true)
    f
  }

  /** Converts the document read from a stream (its encoding taken from the document) into compact JSON. */
  def toJson(in: InputStream, file: String, options: Options): String =
    JsonMethods.compact(JsonMethods.render(toJObject(in, file, options)))

  /** Converts the document read from a reader into compact JSON. */
  def toJson(in: Reader, file: String, options: Options): String =
    JsonMethods.compact(JsonMethods.render(toJObject(in, file, options)))

  def toJObject(in: InputStream, file: String, options: Options): JObject =
    convert(factory.createXMLStreamReader(in), file, options)

  def toJObject(in: Reader, file: String, options: Options): JObject =
    convert(factory.createXMLStreamReader(in), file, options)

  /** An element of the document */
  private final class Node(val ns: String, val name: String, val attributes: Seq[(String, String, String)]) {
    val content: mutable.ArrayBuffer[Any] = mutable.ArrayBuffer.empty // Node or String, in document order
    def attribute(local: String): Option[String] =
      attributes.collectFirst { case ("", `local`, value) => value }
    def children: Iterator[Node] = content.iterator.collect { case n: Node => n }
  }

  private def convert(reader: XMLStreamReader, file: String, options: Options): JObject = {
    val root =
      try parse(reader)
      catch {
        case e: XMLStreamException => throw CdaConversionException(s"$file is not well-formed XML: ${e.getMessage}", e)
      } finally reader.close()
    if (root.ns != HL7_V3 || root.name != "ClinicalDocument")
      throw CdaConversionException(
        s"$file is not a CDA document: its root element is {${root.ns}}${root.name}, not {$HL7_V3}ClinicalDocument"
      )
    val conversion = new Conversion(file, options, indexIds(root))
    val document = conversion.element(root, "ClinicalDocument", inNarrative = false, parentIsTs = false)
    if (conversion.droppedNamespaces.nonEmpty)
      logger.warn(
        s"$file: dropped the elements of namespace(s) ${conversion.droppedNamespaces.mkString(", ")}, which the CDA reader does not read"
      )
    JObject(document.obj :+ (FILE -> JString(file)))
  }

  private def parse(reader: XMLStreamReader): Node = {
    val stack = mutable.Stack.empty[Node]
    var root: Node = null
    while (reader.hasNext) {
      reader.next() match {
        case XMLStreamConstants.START_ELEMENT =>
          val attributes = (0 until reader.getAttributeCount).map(i =>
            (
              Option(reader.getAttributeNamespace(i)).getOrElse(""),
              reader.getAttributeLocalName(i),
              reader.getAttributeValue(i)
            )
          )
          val node = new Node(Option(reader.getNamespaceURI).getOrElse(""), reader.getLocalName, attributes)
          if (stack.isEmpty) root = node else stack.top.content += node
          stack.push(node)
        case XMLStreamConstants.END_ELEMENT =>
          stack.pop()
        case XMLStreamConstants.CHARACTERS | XMLStreamConstants.CDATA | XMLStreamConstants.SPACE if stack.nonEmpty =>
          stack.top.content += reader.getText
        case _ => // comments, processing instructions, the document's start and end
      }
    }
    root
  }

  /** The elements carrying an `ID` attribute, by ID (CDA IDs are unique in a document; the first one wins) */
  private def indexIds(root: Node): Map[String, Node] = {
    val ids = mutable.LinkedHashMap.empty[String, Node]
    def visit(node: Node): Unit = {
      node.attribute("ID").foreach(id => if (!ids.contains(id)) ids.put(id, node))
      node.children.foreach(visit)
    }
    visit(root)
    ids.toMap
  }

  private def normalise(text: String): String = text.replaceAll("\\s+", " ").trim

  /** All the text of a narrative element, in document order, with a space between block elements. */
  private def narrativeText(node: Node): String = {
    val sb = new StringBuilder
    def gather(n: Node): Unit =
      n.content.foreach {
        case s: String => sb.append(s)
        case c: Node if c.name == "br" => sb.append(' ')
        case c: Node if InlineNarrative.contains(c.name) => gather(c)
        case c: Node => sb.append(' '); gather(c); sb.append(' ')
      }
    gather(node)
    normalise(sb.toString)
  }

  /** The state of one document's conversion */
  private final class Conversion(file: String, options: Options, ids: Map[String, Node]) {
    val droppedNamespaces: mutable.LinkedHashSet[String] = mutable.LinkedHashSet.empty

    /** The JSON property name of an element, or none when the element is not read */
    private def elementName(node: Node): Option[String] = node.ns match {
      case HL7_V3 | "" => Some(node.name)
      case SDTC => Some(sdtcName(node.name))
      case other => droppedNamespaces += other; None
    }

    private def sdtcName(name: String): String = "sdtc" + name.head.toUpper + name.tail

    /** The JSON properties of an element's attributes */
    private def attributeProperties(node: Node): Seq[(String, String)] =
      node.attributes.flatMap {
        case ("", name, value) => Some(name -> value)
        case (XSI, "type", value) => Some(XSI_TYPE -> value.substring(value.indexOf(':') + 1))
        case (SDTC, name, value) => Some(sdtcName(name) -> value)
        case _ => None // xsi:schemaLocation and other namespaces' attributes
      }

    def element(node: Node, name: String, inNarrative: Boolean, parentIsTs: Boolean): JObject = {
      val attributes = attributeProperties(node)
      val xsiType = attributes.collectFirst { case (XSI_TYPE, t) => t }
      val isTs = xsiType match {
        case Some(t) => TsTypes.contains(t)
        case None => TsElements.contains(name) || (IntervalParts.contains(name) && parentIsTs)
      }
      val narrative = inNarrative

      val children = mutable.LinkedHashMap.empty[String, mutable.ArrayBuffer[JValue]]
      node.children.foreach { child =>
        elementName(child).foreach { childName =>
          // A section's text is its narrative block
          val childIsNarrative = narrative || (childName == "text" && name == "section")
          children
            .getOrElseUpdate(childName, mutable.ArrayBuffer.empty)
            .append(element(child, childName, childIsNarrative, isTs))
        }
      }

      attributes.map(_._1).find(children.contains).foreach { clash =>
        throw CdaConversionException(
          s"$file: element '$name' has both an attribute and a child element named '$clash'"
        )
      }

      val text =
        if (narrative) narrativeText(node)
        else {
          val own = node.content.collect { case s: String => s }.mkString
          if (node.attribute("representation").contains("B64")) own.replaceAll("\\s+", "") else normalise(own)
        }

      val resolvedText =
        if (name == "reference") node.attribute("value").filter(_.startsWith("#")).flatMap(ref => ids.get(ref.tail))
        else None

      val fhirDateTime =
        if (isTs) node.attribute("value").flatMap(CdaTime.toFhir(_, options.timeZone)) else None

      JObject(
        attributes.map { case (k, v) => k -> JString(v) }.toList ++
          children.map { case (k, values) => k -> JArray(values.toList) } ++
          Option(text).filter(_.nonEmpty).map(XML_TEXT -> JString(_)) ++
          resolvedText.map(narrativeText).filter(_.nonEmpty).map(RESOLVED_TEXT -> JString(_)) ++
          fhirDateTime.map(FHIR_DATE_TIME -> JString(_))
      )
    }
  }
}

/** A document the CDA reader cannot convert: not XML, not a CDA document, or not representable */
case class CdaConversionException(message: String, cause: Throwable = null) extends RuntimeException(message, cause)
