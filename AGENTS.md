# AGENTS.md

Ignifyr (formerly **toFHIR**) — a FHIR-first ETL engine. Scala 2.13 · JDK 21 · Spark 4.3 · Pekko HTTP ·
Maven multi-module.

Full agent/contributor guidance lives in **[CLAUDE.md](CLAUDE.md)** (root) and per-module `CLAUDE.md`
files (`ignifyr-engine/`, `ignifyr-common/`, `ignifyr-cli/`, `ignifyr-connector-file/`, `ignifyr-sink-fhir/`,
`ignifyr-sink-file/`, `ignifyr-testkit/`). This is the Community Edition; the enterprise modules (server,
streaming, scheduling, Kafka, REDCap, …) live in a separate private repository.
Read those first. The essentials:

1. **Naming.** The toFHIR → Ignifyr rename is complete: packages (`io.ignifyr.*`), modules
   (`ignifyr-*`), config keys, and Docker tags all use the new name. Sibling projects are renamed too
   (`srdc/ignifyr-web`, `ignifyr-redcap-service`); the legacy `tofhir` name remains only in the
   README's SwaggerHub link and "formerly" pointers — don't reintroduce it in new code.
2. **Verify with Maven.** `mvn test` for unit tests (fast, no Docker); `mvn -B verify -DskipITs=false` for
   the full build incl. integration tests — which **need Docker running** (MongoDB and a Repofyr, formerly onFHIR, FHIR server via TestContainers).
   Report test results before claiming a change works.
3. **Commit format (SRDC semantic commits):** `<emoji> <type>(<scope>): <subject>` — `:sparkles:` feat,
   `:bug:` fix, `:memo:` docs, `:recycle:` refactor, `:construction_worker:` build, `:white_check_mark:`
   test, `:green_heart:` ci, `:art:` style, `:wrench:` chore, `:zap:` perf. Imperative subject; optional
   `Fixes #N`.
4. **Format before committing:** `mvn scalafmt:format`.

PRs target `main`; CI runs the short tier on every push and the long tier on every PR.
