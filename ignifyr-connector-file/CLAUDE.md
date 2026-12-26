# ignifyr-connector-file — file-system source connector

Community connector that contributes the file-system **source reader** to the engine through the
`IgnifyrExtension` SPI, and owns a connector-local **source-format sub-SPI** so the readable formats
are pluggable. Package root `io.ignifyr.connector.file`. Its only compile dependency is
`ignifyr-engine` (plus test-scope `ignifyr-testkit` and `ignifyr-sink-fhir`); **both** distributions
bundle it — `ignifyr-cli` and `ignifyr-server` — since community modules ship in the enterprise server
too. Apache-2.0-clean — subject to the `ban-enterprise-deps` maven-enforcer gate. The file-system
**sink** lives in its own module, `ignifyr-sink-file`.

It carries no third-party dependency of its own (Spark's csv/parquet readers arrive with `spark-sql`,
which the engine has), so this module is not about dependency isolation: it exists so the engine ships no
concrete reader, and to be the seam that makes file formats pluggable.

## The two-level SPI (the mental model)
The engine's `ExtensionRegistry` discovers this connector; the connector then runs its **own**
ServiceLoader (`FileFormatRegistry`) to discover source formats keyed by content type. **The engine
never resolves a format handler** — only this connector dispatches on source `contentType`. So
adding a format is a pure module move: the enterprise `ignifyr-format-json` (JSON/NDJSON source)
plugs in via its own `META-INF/services` file with zero changes here. The reader stays
format-agnostic. The community `ignifyr-format-cda` (HL7 CDA, content type `cda`) plugs in the same way.
(The sink-format twin — `FileSinkFormat`/`FileSinkFormatRegistry` — lives in
`ignifyr-sink-file`.)

Two qualifications, so you don't over-trust the seam: the engine *does* name file formats — its
`io.ignifyr.engine.model.SourceContentTypes` hardcodes `csv`/`tsv`/`parquet`/`json`/`ndjson`, including
the two whose handlers are enterprise-only — and it names this module's Maven coordinates in
`ExtensionHints`. A genuinely new content type is a pure module move only if it reuses an existing
constant or the job passes a raw string.

## Inline data (`InlineSource`)
A second source type: data given **within the mapping job** (`InlineSource{contentType, content, options}` with
`InlineSourceSettings{name, sourceUri}`), e.g. rows a user pastes to test a mapping with no file to read. Its job
models live in `inline/` and reach `FhirMappingJobFormatter.formats` through `jobModelClasses` (not engine classes).
`InlineDataSourceReader` resolves the same `FileSourceFormat` by content type and calls its `readInline`, so pasted
CSV is read with the same options and schema typing as a CSV file. A format opts in with `readsInline` (csv/tsv here;
json/ndjson in the enterprise `ignifyr-format-json`); parquet does not, and the reader refuses it. The CSV handler
splits the content into records at line breaks outside quoted values and hands Spark a `Dataset[String]`, so a quoted
value may span lines as in a file.

## Layout (`src/main/scala/io/ignifyr/connector/file/`)
- top level — `FileConnectorExtension` (the `IgnifyrExtension` impl), `FileDataSourceReader` (source),
  `FileSourceDiscoverer` (the engine's `SourceDiscoverer` for file sources, see below).
- `inline/` — `InlineSource`/`InlineSourceSettings` (job models) and `InlineDataSourceReader`.
- `format/` — the sub-SPI + plumbing: `FileSourceFormat` (+ `FileSourceReadContext`, `InlineSourceReadContext`,
  `FileDescribeContext`) trait; `FileDescription` (sampled/Spark type mapping and the CSV record reader for
  `describe`);
  `FileFormatRegistry` (the connector-local ServiceLoader registry); `FileFormatHints` +
  `MissingFileFormatException` (install-hint UX).
- `format/source/` — community source handlers: `CsvSourceFormat` (csv **and** tsv, plus zip via
  `SparkUtil.readZip`), `ParquetSourceFormat`.
- `resources/META-INF/services/` — **two** files: one `io.ignifyr.engine.spi.IgnifyrExtension`
  (registers `FileConnectorExtension`) and one for the sub-SPI (`…file.format.FileSourceFormat` →
  csv/parquet).

## Key seams
- `FileDataSourceReader` (`BaseDataSourceReader`) handles the cross-cutting bits — path resolution
  (`hdfs://` vs `FileUtils.getPath`), streaming-dir validation, the streaming `filename` log column,
  the `distinct` option — then delegates the read to `FileFormatRegistry.sourceFormat(contentType)`.
- `FileConnectorExtension.initialize()` force-materializes the source-format registry at startup
  (mirrors `ExtensionRegistry.init()`) so a **duplicate** content-type fails fast at load — while a
  **missing** format stays lazy (a job naming it parses fine and fails only at first read with
  `MissingFileFormatException`, whose message names the enterprise module to install).
  `extraCapabilities` surfaces the installed source-format keys to the `list-plugins` command (the
  engine can't introspect the sub-registry itself).

## Source discovery
`FileSourceDiscoverer` lists the data folder's `csv`/`tsv`/`json`/`ndjson`/`parquet` files (a folder named with
such an extension, as Spark writes Parquet, is one table; `.`/`_` entries are skipped; local folders only, `hdfs://`
is refused) and asks each file's format handler to `describe` it. `describe` is a defaulted method of the sub-SPI:
CSV/TSV read the header and the first record only (types sampled from that record, never returned), Parquet its
footer schema through Spark; a format that does not override it (or a content type no installed module reads) leaves
the file listed as `unreadable` (`unsupported`), so the enterprise `ignifyr-format-json` adds JSON by overriding it.

## Tests
Tier-split (surefire disabled). **Short** (`wildcardSuites=io.ignifyr.connector.file`, no Docker):
`FileDataSourceReaderTest`, `FileDataSourceReaderOptionsTest`, `CsvDeclaredStringColumnsTest`,
`InlineDataSourceReaderTest` (inline data: registration, job JSON, schema typing, quoted multi-line values, required
columns, refusal of binary/uninstalled formats),
`BatchExecutionOnBatchingExecutorTest`, `FileSourceDiscovererTest`, `FileConnectorExtensionSpec` (discovery,
`extraCapabilities`, the missing-format install-hint UX, **and** the duplicate-content-type guard — the
latter asserted on `FileFormatRegistry.indexUnique`, which is `private[file]` for exactly that reason,
since ServiceLoader input can't be staged on the test classpath). **Long**
(`membersOnlySuites=io.ignifyr.integrationtest`, gated on `${skipITs}`, Docker/Repofyr):
`FhirMappingJobManagerTest` — writes through the FHIR sink, so `ignifyr-sink-fhir` is a test-scope dep.
Run it with `mvn -B verify -pl ignifyr-connector-file -DskipITs=false`. The shared harness + fixtures come
from `ignifyr-testkit` (test scope).

`CsvDeclaredStringColumnsTest` pins the csv handler's one piece of type logic: a source with a `preprocessSql` is read
with Spark's inference, but a column the mapping's schema declares as a string is never inferred as a number (codes
would lose their zeros); an explicit `inferSchema` option still wins either way.
`BatchExecutionOnBatchingExecutorTest` runs a batch execution on a Pekko dispatcher and asserts that callbacks queued
behind the launch are not held until the source is read. It lives here, not in the engine, because the engine ships no
source to read; it guards the `blocking` markers in `FhirMappingJobManager`, without which the server answers a run
request only after the source has been read and counted.

`FileDataSourceReaderOptionsTest` pins the two things the reader does *around* the format handler and
nobody else covers: the `distinct` read option, and path resolution — an `hdfs://` data folder is handed
through verbatim while every other path resolves against the workspace folder. That second case is
guarded deliberately: a scheme special-case on the **write** side once turned parquet output into text
(see `ignifyr-sink-file/CLAUDE.md`), so the read side's one branch is now pinned rather than assumed.
