# acryl-spark-lineage Module

This module integrates OpenLineage with DataHub's Spark lineage collection. It contains shadowed and modified OpenLineage classes to support custom functionality.

## Architecture

This module:

- Builds shadow JARs for multiple Scala versions (2.12 and 2.13), compiling its own sources once per
  Scala binary version — see "Scala cross-compilation" below
- Contains custom OpenLineage class implementations
- Depends on `io.openlineage:openlineage-spark` as specified by `ext.openLineageVersion` in the root `build.gradle`

## OpenLineage Version Upgrade Process

### Current Version

The OpenLineage version is defined in the root `build.gradle`:

```gradle
ext.openLineageVersion = '1.55.0'
```

**Last upgraded:** October 31, 2026 (from 1.53.0 to 1.55.0)

**Key changes across 1.54.0 → 1.55.0:**

- ✅ Delta MERGE sources behind joins, filters, aggregates and temp views are traversed upstream
  (`MergeSourceDatasetTraversal`, OpenLineage #5080), so DataHub's shadowed MERGE input builders
  were dropped. Pinned by `SparkDeltaMergeJoinSourceSmokeTest` (1.55)
- ✅ Upstream's `RddDatasetInfoExtractor` adopted the null-safe Spark 3.4+ `filePath` lookup and
  debug-level extraction misses (OpenLineage #5082), so DataHub's shadowed copy was dropped (1.55)
- ✅ Kafka streaming inputs on Databricks, which ships the shaded
  `kafkashaded.org.apache.kafka.common.TopicPartition` (OpenLineage #5101), merged into DataHub's
  `TopicPartitionProxy` (1.55)
- ✅ JDBC: fully qualified `dbtable` names are no longer prefixed with the URL database, and column
  lineage inputs use the same qualified names as the event inputs (1.54)
- ✅ Non-Kafka Structured Streaming V2 writes (e.g. Iceberg sinks) emit catalog-aware outputs
  through `WriteToDataSourceV2DatasetBuilder` on Spark 3.2+ when the write carries a
  `DataSourceV2Relation` (`toTable()`-style writes) (1.54)
- ✅ Column lineage for CTAS/RTAS, computed MERGE assignments and Iceberg MERGE source columns;
  Iceberg `rewrite_data_files` datasets on Spark 4.1 (1.54-1.55)
- ⚡ Metadata-only DELETEs on DSv2 tables get the target table in the job name
  (`<app>.delete_from_table.<table>`); only visible in DataHub with `coalesce_jobs=false` (1.54)
- 🐛 Iceberg metrics fixes, Iceberg input statistics skipped when the facet is disabled,
  facet-builder failures isolated, V2 datasets kept when the version lookup fails (1.54-1.55)
- 🔌 Java client: HTTP proxy, Unix domain socket and OAuth 2.0 transports (1.54); string settings
  that look like numbers or booleans stay text (1.55). The agent's DataHub emitters are unaffected

**Key changes across 1.51.0 → 1.53.0:**

- ✅ OpenLineage's Spark integration now includes Spark 4.2 compatibility, including the
  `CatalogManager` interface change; DataHub's Spark 4 smoke baseline remains on Spark 4.0 (1.53)
- ✅ ClickHouse V2 catalogs now emit dataset identifiers plus catalog and storage facets through
  the official ClickHouse Spark connector (1.53)
- ✅ Databricks Unity Catalog symlinks now use the stable `unity-catalog` namespace and a
  catalog-qualified table name; Spark 4 also gains an open source Unity Catalog handler (1.51)
- ✅ Parent-run context can forward facets for both the parent and root run/job through the generic
  OpenLineage context payload (1.52)
- ⚡ Spark output coverage now includes append-mode `insertInto`, `LOAD DATA`, Spark 4 V1
  micro-batch writes, and additional Databricks CTAS, COPY, UPDATE, and DELETE plan variants
- ⚡ SQL lineage now covers additional nested joins and predicate/assignment subqueries, and Spark
  lifecycle state is cleaned up after completion (1.52-1.53)
- 📐 OpenLineage 1.53 adds explicit-lineage model facets. DataHub accepts the newer model while
  retaining its existing conversion behavior; no DataHub-specific mapping is added in this upgrade
- 🔒 Upstream Java integrations moved to Jackson 2.18.9. DataHub's enforced Jackson BOM remains the
  authority for the converter and shaded artifacts

### Architecture: Patch-Based Customization System

DataHub maintains customizations to OpenLineage through a **version-organized patch-based system**:

```
patches/
└── datahub-customizations/      # Versioned patch files (committed to git)
    ├── v1.55.0/                 # Patches for OpenLineage 1.55.0 (current)
    ├── v1.53.0/                 # Patches for OpenLineage 1.53.0 (historical)
    │   ├── Vendors.patch
    │   ├── PathUtils.patch
    │   └── ...
    ├── v1.50.0/                 # Patches for OpenLineage 1.50.0 (historical)
    ├── v1.45.0/                 # Patches for OpenLineage 1.45.0 (historical)
    ├── v1.38.0/                 # Patches for OpenLineage 1.38.0 (historical)
    └── v1.33.0/                 # Patches for OpenLineage 1.33.0 (historical)
        └── ...

# Temporary files (NOT committed, downloaded when patching):
patches/upstream-<version>/      # Original OpenLineage files
patches/backup-<timestamp>/      # Automatic backups during upgrades
```

**Important**: Only `patches/datahub-customizations/` is version controlled. Each OpenLineage version has its own subdirectory (e.g., `v1.55.0/`) containing patches specific to that version. Upstream and backup files are temporary and excluded via `.gitignore`.

### Shadowed Classes Location

Custom OpenLineage implementations are in:

```
src/main/java/io/openlineage/
```

These files are OpenLineage source files with DataHub-specific modifications applied via patches.

### Known Customizations (v1.55.0)

Tracked via patch files in `patches/datahub-customizations/v1.55.0/`:

1. **`Vendors.patch`**: Adds `RedshiftVendor` to the vendors list. Upstream has no Spark Redshift
   vendor, and vendors load only from this list. Guarded by `VendorsTest`
2. **`PathUtils.patch`**: "Table outside warehouse" symlink handling. Upstream removed this symlink
   on purpose (OpenLineage #2767), so without it Delta `LOCATION` tables outside the warehouse get
   only path URNs when no metastore, Glue or Unity Catalog is configured. Guarded by
   `PathUtilsTest.tableOutsideWarehouseKeepsLocationBasedSymlink`
3. **`PlanUtils.patch`**: Maps scanned file paths to their `path_spec` table inside the agent
   (DataHub's `HdfsPathDataset`), so the partition files of one table collapse into one input.
   Upstream only turns a file into its parent directory. Guarded by `PlanUtilsPathSpecSmokeTest`
4. **`TopicPartitionProxy.patch`**: Assembles the expected `org.apache.kafka.common.TopicPartition`
   name at runtime so the shadow-jar relocator cannot rewrite it (issue #19005) — see
   "Shading vs. reflection by class name" below. Upstream's Databricks `kafkashaded.` alias is
   derived from that runtime value, so it is not a single literal either. Guarded by
   `ShadedReflectionClassNameTest` and `KafkaStreamingLineageTest` (`sparkSmoke4Test`)
5. **`JdbcUrlSanitizer.patch`** (from `openlineage-java`, not `openlineage-spark`): upstream's
   fallback for JDBC URLs no extractor parses only strips `[A-Za-z0-9_%]` credentials, so a
   password holding `?`, `#`, `;` or `@` landed in the dataset namespace. Our copy keeps a plain
   `host[:port]` or the scheme alone. Guarded by `JdbcUrlSanitizerTest`

Each guard test above fails when our copy is deleted and upstream's ships instead (checked for
the 1.55 upgrade). Repeat that check on an upgrade: delete one shadowed file, run `test`,
`sparkRealSmokeTest` and `sparkSmoke4Test`, and restore it.

**The rule for keeping a customization:** a shadowed copy stays only while it changes the lineage
we emit, and a test shows that change. Every shadowed class is a standing runtime risk: upstream's
precompiled classes keep calling into whatever class sits at that path, so a method upstream adds
and our copy lacks becomes a `NoSuchMethodError` in production. Before carrying a patch through an
upgrade, check that upstream still lacks the behaviour.

**Removed customizations.** These were deleted in
the OpenLineage 1.55 upgrade ([#20404](https://github.com/datahub-project/datahub/pull/20404)), because
upstream OpenLineage already covers them, or they never ran. Do not re-vendor them on an upgrade:

| Removed                                                                          | Why it was redundant                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| -------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `SaveIntoDataSourceCommandVisitor`                                               | The Delta `saveAsTable` branches were unreachable: Spark plans a Delta `saveAsTable` as `CreateTableAsSelect`, never as `SaveIntoDataSourceCommand`, and `QueryExecution.sqlText()` does not exist. The JDBC guard duplicated `PlanUtils.safeApply`. Pinned by `SparkDeltaSaveAsTableSmokeTest`.                                                                                                                                                                               |
| `WriteToDataSourceV2Visitor`                                                     | Its sink-name match never fired: file, `foreachBatch` and Delta sinks are V1 sinks, handled by upstream's `WriteToMicroBatchDataSourceV1DatasetBuilder`.                                                                                                                                                                                                                                                                                                                       |
| `StreamingDataSourceV2RelationVisitor`, `FileStreamMicroBatchStreamStrategy`     | File stream sources are V1; each micro-batch is a `LogicalRelation` that upstream reports. Pinned by `SparkFileStreamSourceSmokeTest`.                                                                                                                                                                                                                                                                                                                                         |
| `RemovePathPatternUtils`                                                         | A no-op: OpenLineage dataset names carry no scheme, so its `HdfsPathDataset` call always fell back to the input. It also disabled upstream's `spark.openlineage.dataset.removePath.pattern`. PathSpec is applied by the converter.                                                                                                                                                                                                                                             |
| `VendorsContext`, `VendorsImpl`                                                  | Byte-identical to upstream.                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `JdbcSparkUtils`                                                                 | A stale fork of upstream 1.39. Aliased and join `dbtable`s became table names the converter could not turn into URIs, so those reads lost their inputs. Pinned by `SparkJdbcAliasDbtableSmokeTest` and `SparkJdbcJoinDbtableSmokeTest`; `SparkJdbcQuotedDbtableSmokeTest` pins the quoted-identifier case that 1.55 still drops.                                                                                                                                               |
| `SparkOpenLineageExtensionVisitorWrapper`                                        | Only changed logging, and in doing so disabled upstream's class-loader injection (OpenLineage #3407) for connectors loaded by another class loader. On Java 17+ that injection also needs `--add-opens=java.base/java.security`; without it upstream logs a warning and carries on. `SparkExtensionProviderInjectionSmokeTest` verifies that lineage is still emitted when injection fails under the smoke suite's default JVM flags; it does not verify successful injection. |
| `MergeIntoCommandInputDatasetBuilder`, `MergeIntoCommandEdgeInputDatasetBuilder` | Upstream 1.55's `MergeSourceDatasetTraversal` (OpenLineage #5080) walks a MERGE source the way our copies did: delegate the node, and recurse into its children when nothing resolves. Pinned by `SparkDeltaMergeJoinSourceSmokeTest`.                                                                                                                                                                                                                                         |
| `RddDatasetInfoExtractor`                                                        | Upstream 1.55 (OpenLineage #5082) adopted the null-safe Spark 3.4+ `filePath` lookup and debug-level extraction misses. The rest only made our copy compile against Spark 3.5, and one rare warning stays at WARN.                                                                                                                                                                                                                                                             |

**DataHub-specific files (no upstream equivalent):**

- **Redshift vendor** (`spark/agent/vendor/redshift/*`): Complete custom implementation.

### Shading vs. reflection by class name (recurring hazard)

Shadow rewrites **string constants** in the constant pool, not just bytecode symbols. A relocation is
only safe if every runtime reference to the package is a bytecode symbol. The moment a class name
crosses into a `String` — `Class.forName`, `loadClass`, comparing `getCanonicalName()`, an SPI
descriptor — shading rewrites it too, and the failure is silent: visitors stop matching and lineage
is simply absent, with no stack trace an operator would notice.

This has now bitten three times, so treat it as a standing review item when touching relocations:

| Case                                    | Why it broke                                                       | Fix                          |
| --------------------------------------- | ------------------------------------------------------------------ | ---------------------------- |
| `io.openlineage.sql` (#18558)           | JNI symbols baked into the Rust lib as `Java_io_openlineage_sql_*` | `exclude` from relocation    |
| `io.openlineage.spark.extension`        | SPI that connectors implement at its canonical name                | `exclude` from relocation    |
| `org.apache.kafka` (#19005)             | `TopicPartitionProxy` compares `getCanonicalName()` to a constant  | assemble the name at runtime |
| `io.github.spark_redshift_...` (#19005) | `compileOnly`, so the rewritten name resolves nowhere              | `exclude` from relocation    |

**Choosing between the two fixes:**

- The package is **never bundled** (`compileOnly`/`provided`) or must keep its canonical name →
  `exclude` it from the relocation. This also fixes `checkcast`/method references, which a
  string-level workaround cannot.
- The package **is** bundled and genuinely needs relocating (the agent ships a Kafka client for its
  emitter) → keep the relocation and stop the _name_ from being a single relocatable literal, e.g.
  `String.join(".", "org", "apache", "kafka", "common", "TopicPartition")`. Note that
  `"prefix " + CONSTANT` does **not** work: javac folds compile-time constants into one literal.

Both are enforced by `scripts/check_jar.sh`, which scans the constant pools of the shaded
OpenLineage/DataHub classes for host-supplied package names rewritten under `io.acryl.shaded.`.
`ShadedReflectionClassNameTest` (in `sparkSmoke4`) covers the same invariant behaviourally against
the real jar. When debugging by hand, use `grep -a`, **not** `strings`: a `.class` file begins with
`0xCAFEBABE`, the same magic as a Mach-O universal binary, so macOS `strings` refuses to scan it.

### Scala cross-compilation (2.12 vs 2.13)

The module's sources are compiled **twice**: `main` against a Scala 2.12 Spark/OpenLineage classpath,
and the `scala213` source set (same `src/main/java`, declared in `build.gradle`) against the 2.13
one. `shadowJar_2_12` packages `sourceSets.main.output`, `shadowJar_2_13` packages
`sourceSets.scala213.output`.

**Why one compilation cannot serve both** (issue #19289): javac bakes the declared return type of a
call into its `invokevirtual` descriptor, and the JVM resolves methods on the _full_ descriptor,
return type included. Every Spark API returning a `Seq` therefore has a different descriptor per
cross-build:

| Call site                                         | Scala 2.12                 | Scala 2.13                           |
| ------------------------------------------------- | -------------------------- | ------------------------------------ |
| `FileScanRDD.filePartitions()`, `UnionRDD.rdds()` | `()Lscala/collection/Seq;` | `()Lscala/collection/immutable/Seq;` |
| `LogicalPlan.output()`, `TreeNode.children()`     | `()Lscala/collection/Seq;` | `()Lscala/collection/immutable/Seq;` |
| `ArrayBuffer.toSeq()`                             | `()Lscala/collection/Seq;` | `()Lscala/collection/immutable/Seq;` |

Shipping the 2.12 output inside `_2.13` threw `NoSuchMethodError` at each of those. On the RDD path
that is _fatal_, not merely lossy: it is an `Error`, so `catch (Exception)` does not stop it and it
is not covered by `PlanUtils.safeApply`'s `NoSuchMethodError` guard — Spark's `tryOrStopSparkContext`
shuts the SparkContext down and the application fails.

Note this was **masked** until the duplicate-entry fix in #19254: the jar previously carried both our
copy and upstream's genuinely cross-compiled `openlineage-spark_2.13` copy at the same path, and the
JVM resolves the _last_ zip entry — so on 2.13 the correct upstream classes loaded and every DataHub
customization was silently inert. Two invariants have to hold together: our copy must win, **and**
the winning copy must be compiled for the artifact's Scala binary version.

**Keeping the two classpaths in step.** The 2.13 declarations mirror the `main` ones with `_2.13`
coordinates. Spark 3.5.0 publishes both cross-builds, so both compilations target the same Spark API
baseline. One `compileOnly` reference point, `spark-redshift`, has no 2.13 release at the version the
2.12 side pins, so the nearest published 2.13 build is used non-transitively; it contributes no
Scala-collection descriptor, so the exact version does not affect the shipped bytecode. `scala213*` configurations are excluded from dependency locking, for
the same reason the per-Scala shadow jars use detached configurations.

**Enforcement.** `scripts/check_jar.sh` asserts the discriminator `()Lscala/collection/Seq;` is
_present_ in this project's classes in `_2.12` and _absent_ everywhere in `_2.13` — both directions,
so the two assertions are mutually exclusive and one output feeding both jars cannot pass.
`ShadedScalaBinaryVersionTest` (in `sparkSmoke4`) covers it behaviourally on a real Spark 4 runtime,
driving upstream's `RddDatasetInfoExtractor` over a genuine `FileScanRDD` and `UnionRDD`; the
extractor calls into DataHub's shadowed `PathUtils` and `PlanUtils`. Descriptors live in
the constant pool as plain UTF-8, so `grep -a '()Lscala/collection/Seq;'` over a `.class` file is a
valid hand check — but the mirror image is not: `ScalaConversionUtils.asScalaSeqEmpty()` returns
`immutable.Seq` in _both_ cross-builds.

### Relationship to upstream trimmers & the CLL consistency gap

Upstream OpenLineage (since 1.39, PR #3996) ships **dataset name trimmers** — heuristic,
on-by-default strippers for common partition patterns (`key=value`, date dirs, `yyyy/MM/dd`,
`yyyyMM`), configurable via `spark.openlineage.dataset.disabledTrimmers` / `.extraTrimmers`.
DataHub's **PathSpec** (`spark.datahub.platform.<p>.path_spec_list` with `{table}` markers) is a
different mechanism: explicit pattern matching that also assigns platform-instance/env per path and
strips arbitrary filenames/regex.

They are **complementary, not replacements**: upstream trimmers auto-handle partition dirs but leave
the trailing filename; PathSpec does explicit `{table}` mapping with richer metadata. Full coverage
generally wants both.

**Default behavior in this plugin (`DatahubSparkListener.configureDatasetTrimmers`).** The upstream
trimmers run _before_ DataHub's path handling, so with a DataHub path-trimming mechanism configured
they double-transform names and can break patterns that reference partition segments. Therefore the
plugin **disables the OpenLineage trimmers when DataHub already does its own path trimming** — i.e.
when a `path_spec_list` or a `file_partition_regexp` is set — and otherwise leaves them on (upstream
default). Override explicitly with `spark.datahub.metadata.dataset.openLineageTrimmersEnabled`
(`true` forces them on, `false` forces them off); a directly-set
`spark.openlineage.dataset.disabledTrimmers` always wins.

**Known gap — column-level lineage (CLL) can point at untrimmed URNs.** The converter applies
PathSpec to both dataset names and CLL input fields (`OpenLineageToDataHub.convertOpenlineageDatasetToDatasetUrn`),
so the two normally agree. They diverge where the `PlanUtils` patch has already rewritten a dataset
path inside the agent while upstream builds CLL from the raw root paths: PathSpecs written with an
`s3a`/`abfs`/`wasb` scheme, which match the raw Hadoop path before OpenLineage normalizes the scheme,
and file-vs-directory differences. CLL `schemaField` URNs can then reference a name that doesn't
match the emitted dataset entity (CLL looks broken in the UI). Upstream trimmers avoid this because
they run inside `ColumnLevelLineageBuilder` (`DatasetReducerUtils.trimDatasetIdentifier`). The
strategic fix is to apply PathSpec at the trimmer layer (a DataHub `DatasetNameTrimmer`) so CLL
consistency comes for free and the `PlanUtils` patch can eventually be dropped. See the tracker for
the phased plan.

### Upgrade Process (3-way merge — the reliable path)

The 1.33→1.38→1.45→1.50→1.53→1.55 upgrades showed that the only robust way to move a **patch-tracked**
vendored file forward is a **3-way merge**: replay upstream's `old→new` delta on top of our
customized copy. Blindly copying new upstream and replaying the old patch (what
`upgrade-openlineage.sh` attempts) breaks whenever upstream changed a patched file — e.g. OL 1.48's
`DatasetFactory` builder refactor rewrote
call sites in several patched files. Prefer the steps below; treat `upgrade-openlineage.sh` as an
optional first pass only.

1. **Fetch both the old and new upstream** (the old version is the merge base):

   ```bash
   ./scripts/fetch-upstream.sh <old-version>   # e.g. 1.53.0
   ./scripts/fetch-upstream.sh <new-version>   # e.g. 1.55.0
   ```

2. **3-way merge each patch-tracked file** (see "Known Customizations" for the list). `git merge-file`
   applies the upstream `old→new` delta onto our current customized file, marking only real overlaps:

   ```bash
   f=spark/agent/util/PathUtils.java   # repeat per patched file
   git merge-file -p \
     src/main/java/io/openlineage/$f \
     patches/upstream-<old-version>/$f \
     patches/upstream-<new-version>/$f > /tmp/merged
   [ $? -le 1 ] && mv /tmp/merged src/main/java/io/openlineage/$f  # >1 = error: source untouched
   ```

   Files upstream didn't touch merge cleanly (empty delta). Resolve any conflict markers by hand.

3. **Port the DataHub-specific files by hand** — the redshift vendor has **no upstream** to merge
   against, so adapt it directly to any changed OL/Spark APIs (see step 6).

4. **Bump the version** in the root `build.gradle`:

   ```gradle
   ext.openLineageVersion = '<new-version>'
   ```

5. **Regenerate lockfiles**, then **verify Spotless entries survived**:

   ```bash
   ./gradlew resolveAndLockAll --write-locks
   ```

   ⚠️ Some environments run `resolveAndLockAll` without realizing Spotless's dynamically-named
   config, silently dropping its locked deps (`google-java-format`, `guava`, `error_prone`, …). After
   regenerating, `git diff` the lockfiles: the only changes should be the genuine OL dependency
   updates. If the `spotless<hash>` entries disappeared, restore them from the pre-change lockfiles.

   ⚠️ The lock task only _warns_ when a configuration fails to resolve, and leaves that
   configuration's old entries in place. In the 1.55 upgrade the `metadata-service` test
   classpaths failed this way, splitting `openlineage-java` into a new-version line for the runtime
   configurations and an old-version line for `testCompileClasspath`/`testRuntimeClasspath`. Run
   without `-q` to see the warnings. Every lockfile should end up with one `openlineage-*` line
   per artifact, on the new version.

6. **Compile-driven fix of breaking API changes** — compile, fix what breaks, repeat:

   ```bash
   ./gradlew :metadata-integration:java:openlineage-converter:compileJava \
             :metadata-integration:java:acryl-spark-lineage:compileTestJava \
             :metadata-integration:java:acryl-spark-lineage:compileScala213Java
   ```

   `compileScala213Java` is the second (Scala 2.13) compilation of the same sources — an OL or Spark
   API change can break only that one, and `compileTestJava` would not notice.

7. **Drop backports upstream now ships natively.** Check the OL changelog for the intervening
   versions and remove any DataHub workaround that became redundant (e.g. the `AwsUtils` Glue-ARN
   backport was removed once OL 1.46 shipped `isIcebergUsingGlue`).

8. **Regenerate the customization patches**:

   ```bash
   ./scripts/generate-patches.sh <new-version>
   ```

9. **Run the tests** (see below) — including the real-Spark and Spark 4 smoke suites.

### Testing an upgrade

```bash
# Unit tests + shaded-jar leak check (fast, no Docker)
./gradlew :metadata-integration:java:acryl-spark-lineage:test \
          :metadata-integration:java:acryl-spark-lineage:checkShadowJar
./gradlew :metadata-integration:java:openlineage-converter:test

# Real-Spark 3.5 (Scala 2.12) smoke suite — requires Docker (testcontainers/moto)
./gradlew :metadata-integration:java:acryl-spark-lineage:sparkRealSmokeTest

# Apache Spark 4.x (Scala 2.13) compatibility — requires Docker + JDK 17+; runs against the
# shaded 2.13 agent jar (see the Spark 4 note below)
./gradlew :metadata-integration:java:acryl-spark-lineage:sparkSmoke4Test
```

The `sparkRealSmokeTest` and `sparkSmoke4Test` tasks are also run by the `spark-smoke-test` CI
workflow, so an upgrade that passes them locally is what CI will verify.

### Spark 4.x compatibility (`sparkSmoke4Test`)

Spark 4 is **Scala 2.13 + Java 17+**, so its smoke test lives in its own `src/sparkSmoke4`
source set and runs against the real shaded `shadowJar_2_13` jar (where our bundled deps are
relocated under `io.acryl.shaded`, avoiding clashes with Spark 4's own antlr/jackson). It forces
`antlr4-runtime` to 4.13.x for Spark 4's `SqlBaseLexer` (the repo otherwise pins 4.9.3) and is
excluded from dependency locking (its Spark 4 deps are test-only, not part of the shipped artifact).

### Understanding Patch Files

Patch files show exactly what DataHub customized:

```bash
# View a specific customization for v1.55.0
cat patches/datahub-customizations/v1.55.0/Vendors.patch

# Example output shows:
# - Lines removed from upstream (-)
# - Lines added by DataHub (+)
# - Context around changes
```

### Adding New Customizations

If you need to customize additional files:

1. Make your changes to files in `src/main/java/io/openlineage/`
2. Regenerate patches:
   ```bash
   ./scripts/generate-patches.sh <current-version>
   ```
3. The script will update `patches/datahub-customizations/` with your new changes

### Troubleshooting

**Patch conflicts during upgrade:**

- The upgrade script preserves backups in `patches/backup-<timestamp>/`
- Manually merge by comparing:
  - Your backup (shows DataHub customizations)
  - New upstream (shows OpenLineage changes)
  - Existing patch (shows what customizations to preserve)

**Files that are entirely DataHub-specific:**

- Redshift vendor files - Complete custom Redshift support
- These have `.note` files instead of `.patch` files

**Debugging patches:**

```bash
# Dry-run to see if patch will apply cleanly
patch --dry-run src/main/java/io/openlineage/spark/api/Vendors.java \
  < patches/datahub-customizations/v1.55.0/Vendors.patch

# See what a patch would change
patch --dry-run src/main/java/io/openlineage/spark/api/Vendors.java \
  < patches/datahub-customizations/v1.55.0/Vendors.patch | less
```

### Debugging

To see resolved dependencies for each Scala version:

```bash
./gradlew :metadata-integration:java:acryl-spark-lineage:debugDependencies
```

## Build Tasks

**Building from repository root:**

```bash
# Build all shadow JARs (both Scala 2.12 and 2.13)
./gradlew :metadata-integration:java:acryl-spark-lineage:shadowJar

# Build specific Scala version
./gradlew :metadata-integration:java:acryl-spark-lineage:shadowJar_2_12
./gradlew :metadata-integration:java:acryl-spark-lineage:shadowJar_2_13

# Run tests
./gradlew :metadata-integration:java:acryl-spark-lineage:test

# Run integration tests
./gradlew :metadata-integration:java:acryl-spark-lineage:integrationTest

# Full build with tests
./gradlew :metadata-integration:java:acryl-spark-lineage:build
```

**Note:** builds on the repo's JDK toolchain (see `build.gradle`); no separate Java install is needed. The shadow JARs are output to `build/libs/` with filenames like:

- `acryl-spark-lineage_2.12-<version>.jar`
- `acryl-spark-lineage_2.13-<version>.jar`

## Changelog and Release Notes

The agent's release notes are the `## Changelog` section of [`README.md`](README.md). There is no
separate `CHANGELOG.md`, and nothing generates it — regenerate it by hand whenever the released
versions have drifted ahead of the newest documented one.

### Why this is manual

The jar is published on **every** DataHub release and takes that release's version from
`versioning.gradle`, which reads `build/version.json` derived from the git tag. Nothing in this
module declares a version. Most releases therefore ship a jar with no agent changes in it. The
changelog lists only the versions that changed, and you attribute every entry to a release by
hand.

### Attribute commits to releases

Collect commits over a **date window on `origin/master`**, then resolve each one with
`git tag --contains`. Both ends of that recipe avoid branch topology, which is the part that goes
wrong. Two traps make the obvious approaches return nonsense:

- **Release tags are not on `master`.** Patch lines are tagged on release branches, so
  `git merge-base --is-ancestor v1.7.0.10 master` is false and a `v1.7.0.10..HEAD` range comes
  back nearly empty.
- **Version order is not time order.** `v1.8.0rc3` was tagged 2026-09-07, ten days _before_
  `v1.7.0.11rc4` on 2026-09-17, and `v1.7.0.1` (2026-09-03) came a month after `v1.7.0.2`
  (2026-08-06). Neither `sort -V | tail -1` nor a range between adjacent tags means what it looks
  like it means.

Run this from the repository root, with `<last-documented>` set to the newest version already in
the changelog:

```bash
# Releases are tagged on the acryl remote; master lives on origin.
git fetch acryl --tags && git fetch origin

# Collect every commit that reaches the published jar, from the last documented release onward.
SINCE=$(git log -1 --format=%cI v<last-documented>)
git log --format='%H|%ci|%s' --since="$SINCE" origin/master -- \
  metadata-integration/java/acryl-spark-lineage/ \
  metadata-integration/java/openlineage-converter/ \
  metadata-integration/java/datahub-client/src/main/ > /tmp/spark_commits.txt

# Map each commit to the lowest-numbered GA release that contains it.
while IFS='|' read -r sha date subj; do
  tag=$(git tag --contains "$sha" | grep -E '^v[0-9]+\.[0-9]+\.[0-9]+(\.[0-9]+)?$' | sort -V | head -1)
  printf "%-12s %s  %s\n" "${tag:--unreleased-}" "${date:0:10}" "$subj"
done < /tmp/spark_commits.txt | tac
```

Commits that resolve to no tag are unreleased and belong under `### Next`. A commit that reached a
release only as a cherry-pick keeps a different SHA on the release branch. Spot-check anything that
looks like it should have shipped: `git log --all --grep '#<pr-number>)'`.

### Which paths count

| Path                                                 | Why it reaches the jar                              |
| ---------------------------------------------------- | --------------------------------------------------- |
| `metadata-integration/java/acryl-spark-lineage/`     | The agent itself                                    |
| `metadata-integration/java/openlineage-converter/`   | Shared OpenLineage-to-DataHub conversion, shaded in |
| `metadata-integration/java/datahub-client/src/main/` | The REST, Kafka, file and S3 emitters, shaded in    |

Skip changes confined to `src/test/`, `spark-smoke-test/`, or test-only `build.gradle`
dependencies — they never reach users. To decide whether a dependency bump is user-visible, look
at the runtime entries in its lockfile diff:

```bash
git show <sha> --format="" -- metadata-integration/java/acryl-spark-lineage/gradle.lockfile \
  | grep '^[-+]' | grep 'runtimeClasspath' | grep -v 'testRuntimeClasspath$'
```

### Confirm what was actually published

Tags and published jars are not the same set: some tags never reach GA, and release candidates are
published too. Check Maven Central before writing version headings:

```bash
curl -s https://repo1.maven.org/maven2/io/acryl/acryl-spark-lineage_2.12/maven-metadata.xml \
  | grep -o '<version>[^<]*</version>' | sed 's/<[^>]*>//g'
```

Give a heading only to GA versions. Keep changes that exist solely in an `rc` under `### Next`
until that GA release ships.

### Write the entries

Match the conventions already in `README.md`:

- Order versions newest first, above `### Version 0.2.18`.
- Group bullets under `_Changes_`, `_Fixes_` and `_Dependencies_`.
- Link each PR as `([#19254](https://github.com/datahub-project/datahub/pull/19254))`.
- Describe the user-visible symptom of a fix, not the patch. Readers decide whether to upgrade
  from the symptom.
- Name any config key a change adds or alters, and update the "Configuration Options" table in the
  same pass.
- After a run of unlisted versions, state the gap — for example,
  `_No agent changes in 1.7.0, 1.7.0.1, 1.7.0.2, 1.7.0.3, 1.7.0.6 or 1.7.0.7._` — so a reader can
  tell a deliberate gap from a missing entry.

Before committing, format with Gradle (never `npx prettier`):

```bash
./gradlew :datahub-web-react:mdPrettierWrite
```

### Prompt to hand an agent

Run this from the repository root:

> Update the `## Changelog` section of
> `metadata-integration/java/acryl-spark-lineage/README.md` to cover every DataHub release
> published since the newest version documented there.
>
> Follow the "Changelog and Release Notes" runbook in
> `metadata-integration/java/acryl-spark-lineage/AGENTS.md`. In particular:
>
> - Run `git fetch acryl --tags && git fetch origin` first; releases are tagged on the `acryl`
>   remote and `master` lives on `origin`.
> - Collect candidate commits with a `--since` date window on `origin/master`, then attribute each
>   one with `git tag --contains <sha>`. Never range between two tags and never use `HEAD` as the
>   endpoint: release tags sit on release branches, and version order is not time order.
> - Cover `acryl-spark-lineage/`, `openlineage-converter/` and `datahub-client/src/main/`, and
>   ignore test-only changes.
> - Cross-check against the published versions in
>   `https://repo1.maven.org/maven2/io/acryl/acryl-spark-lineage_2.12/maven-metadata.xml`, and give
>   a heading only to GA versions.
> - State explicitly which versions shipped no agent changes.
> - For each user-facing change, read the diff and describe the symptom a user would see, and name
>   any config key involved.
> - Finish with `./gradlew :datahub-web-react:mdPrettierWrite`.
>
> Show me the diff. Do not commit or push.
