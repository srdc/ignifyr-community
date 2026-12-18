# CDA XML source — design note

Status: built (18.12.2026, plan tasks A2 and A3); written as the proposal reviewed before the build, with what the
build settled at the end. For mapping authors: the README section "HL7 CDA documents (C-CDA)". Tests:
`CdaDocumentConverterTest` (the conversion rules), `CdaSourceFormatTest` (file, folder, zip, inline, a mapping),
`CdaSpecificsTest` (null flavors, templates, narrative references, times and intervals, translations, negation) and
`CdaTimeTest`, on HL7's example CCDs 1 and 2. Scope: read C-CDA R2.1 documents
(CDA R2 XML) in the Community edition so that FHIRPath mappings can address their content. C-CDA 3.0 is still CDA R2
XML with newer template versions, so nothing here is specific to 2.1.

**Before this work** there is no XML or CDA support anywhere in this workspace: no reader, format, schema, mapping or
test in `ignifyr-community`, `ignifyr-enterprise`, `ignifyr-redcap` or `ignifyr-web`. The only mention is the
ignifyr.io home page ("HL7 CDA" among the off-the-shelf mappings), which nothing in the code backs.

## Where it plugs in

A new community module **`ignifyr-format-cda`**: a `FileSourceFormat` for content type `cda` in
`ignifyr-connector-file`'s format sub-SPI, the pattern of the enterprise `ignifyr-format-json`. A job reads CDA with
an ordinary `FileSystemSource` (`"contentType": "cda"`), so the file reader keeps path resolution and `distinct`. It
adds no third-party library: XML is parsed with the JDK's StAX (`javax.xml.stream`), DTDs and external entities
disabled (XXE). One line in `ignifyr-cli/pom.xml` ships it; the enterprise server needs the same line in its pom.

## From XML to something FHIRPath can navigate

Each document is converted to a JSON object, and Spark reads those objects (`spark.read.json` over a
`Dataset[String]`, every leaf a string: `primitivesAsString`) into one nested row per document. The engine already
turns a row into JSON for the mapping (`MappingTaskExecutor.convertRowToJObject`), and onfhir-path reads JSON `null` as
empty and flattens arrays (`FhirPathValueTransformer`, checked in the 5.0.0 source). The conversion follows the
property names of HL7's CDA logical models (`http://hl7.org/cda/stds/core/StructureDefinition/*`), so the HL7 pages
document the paths:

| XML | JSON property | FHIRPath |
|---|---|---|
| child element | its local name, **always an array** | `recordTarget.patientRole.patient.name.given` |
| attribute | its name, a string (`ID`, `root`, `nullFlavor`, `negationInd`, …) | `code.code`, `negationInd = 'true'` |
| text content (ST, ED, …) | `xmlText` (the logical model's name) | `title.xmlText` |
| `xsi:type` | `xsiType` (local type name: `CD`, `IVL_TS`, `PQ`) | `value.where(xsiType = 'PQ')` |
| `sdtc:` element (namespace `urn:hl7-org:sdtc`, by URI not prefix) | `sdtc` + name, as HL7 names them | `sdtcRaceCode` |
| section narrative (`text`, mixed content) | its elements kept as above; every element inside it gets `xmlText` = its whole text, whitespace normalised (inline elements such as `content` and `sub` run on with the text around them, other elements and `br` are separated by a space) | `text.table.tbody.tr.td.xmlText` |

Arrays everywhere keep the Spark schema stable across documents (a repeated element would otherwise be an array in one
document and a struct in another) and change nothing for FHIRPath, which treats one item and a collection alike.
`xmlns` declarations are dropped; elements of any other namespace are dropped with a warning. An attribute and a child
element of the same name on one element is reported as an error, never merged.

The reader adds a few derived properties, all starting with `_` so they cannot clash with CDA names:
- `_text` on a `reference` whose `value` is `#id`: the normalised text of the narrative element with that `ID`
  (looked up across the whole document, as CDA IDs are document-unique). None when no element has that `ID` (HL7's
  own CCD 1 example has such dangling references) or the element holds no text.
- `_fhirDateTime` on a TS-typed element (by `xsiType` `TS`/`IVL_TS`/`IVXB_TS`, or by being `effectiveTime`, `time`,
  `birthTime` or the `low`/`high`/`center` of one): its `value` as a FHIR date/dateTime at the precision given
  (`2012` → `2012`, `20120806` → `2012-08-06`, `201208061030-0500` → `2012-08-06T10:30:00-05:00`). The raw `value`
  stays. FHIR requires a zone with a time; for a TS with a time and no offset the binding's `timeZone` option is
  used, and without one the derived value is the date only (open choice).
- `_file`: the file (and zip entry) the document came from.

`nullFlavor`, `templateId` and `translation` need nothing special: they are ordinary attributes and elements
(`code.translation.where(codeSystem = '2.16.840.1.113883.6.88')`).

## One record = one document

One row per `ClinicalDocument`. Splitting into sections or entries would cut every entry off the header (patient,
author, document id) it needs. A mapping makes one resource per entry with a `{{#e}}`/`{{*}}` section over the
entries: an expression that yields an array yields several resources (`FhirMappingService`, the `JArray` case).

## Schemas

HL7's C-CDA SDs cannot serve as Ignifyr source schemas directly. They are FHIR **R5 logical models** from a CI build
(`hl7.cda.us.ccda#2.1`, draft, 2023-09-29) specialising the core CDA models (`hl7.cda.uv.core`), nested and recursive
(section → section, entryRelationship → act → entryRelationship). Ignifyr's `SchemaConverter` makes a **flat** Spark
schema of a definition's top-level elements and types every complex element as a string; given to a reader, nested CDA
content would arrive as strings. Using them would mean a nested, type-resolving, recursion-limited converter that
understands `xmlAttr`/`xmlText`/`typeAttr`, plus whatever the web UI needs to show such schemas: engine work of
weeks, not part of this plan. So the format ignores the schema (as the JSON format does). A mapping names
`http://hl7.org/cda/stds/core/StructureDefinition/ClinicalDocument` as its source `url`; with no such file in the
schema folder no input validation applies.

## Sources

A single `.xml` file, a folder (its `*.xml` files, not recursive) and a `.zip` archive (each `.xml` entry one
document; the existing `SparkUtil.readZip` splits files into lines and cannot be reused). Also one document given
within the job (`InlineSource`), for previews.

## Out of scope

Streaming (`asStream`), XSD or Schematron validation, generic non-CDA XML, CDA R3, decoding `nonXMLBody`/base64
attachments, turning the narrative into a FHIR `xhtml` div, OID → FHIR system URI mapping (a mapping concern),
nested-schema support in `SchemaConverter`, source discovery (`describe`), the HL7 v2 reader and any US Core mapping.

## Settled in A2

- An element carrying both an `ID` attribute and an `id` element reads fine: Spark keeps both fields, and FHIRPath
  tells them apart (`CdaSourceFormatTest`).
- onfhir-path's FHIRPath accepts identifiers starting with `_` (`_text`, `_fhirDateTime`, `_file`).
- The JDK's StAX reader closes the stream it reads on `close`, so each zip entry is read through a stream that
  ignores it.
- Still open: every row carries the union of all documents' fields as nulls, and schema inference converts each
  document twice. Fine for the HL7 examples; not yet measured on a large Synthea batch.
