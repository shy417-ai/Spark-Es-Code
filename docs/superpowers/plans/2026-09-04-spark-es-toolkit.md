# Spark–ES Toolkit Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build one Maven/Scala project that plans stable module-to-index rules with either the B greedy planner or C SQL planner, then routes daily and backfill Spark data safely to Elasticsearch 7.17.

**Architecture:** Produce one JAR with two Spark entry points: `ModuleIndexPlanner` owns the `module_index_rule` state table and delegates new-module placement to a `Planner` strategy, while `Spark2Es` consumes a fixed rule snapshot and writes business/error rows through ES-Hadoop. Pure allocation and state-transition logic stays independent of Spark where practical; Spark adapters own table I/O, SQL execution, DataFrame routing, and connector calls.

**Tech Stack:** Scala 2.12, Apache Spark 3.x SQL/Hive, Maven, ScalaTest, Elasticsearch-Hadoop `elasticsearch-spark-30_2.12` 7.17.x, Bash.

**Spec:** `docs/superpowers/specs/2026-09-04-spark-es-toolkit-design.md`

## Global Constraints

- Build one Maven module and one deployable JAR.
- Use package root `com.example.sparkes`.
- Compile for Scala 2.12 and Spark 3.x.
- Use Elasticsearch 7.17 and `elasticsearch-spark-30_2.12:7.17.x`.
- Default planner is B (`greedy`); C (`sql`) is selectable with `--planner-type sql`.
- B and C share rule schema, state-transition semantics, validation, and persistence.
- Existing module routing fields never change automatically in daily mode.
- `daily` requires `batch_id`; applying the same batch twice never increments counts twice.
- Spark writes physical indexes with `{es_target_index}`, `_id=doc_id`, and `es.write.operation=index`.
- Do not auto-create/delete production indexes, migrate modules, switch aliases, or store credentials.
- Use TDD for every behavior-bearing task and commit each independently testable deliverable.

## File Map

```text
pom.xml                                           Maven build and dependency versions
.gitignore                                        Build, log, IDE, and secret exclusions
conf/application-example.conf                     Non-secret deployment example
src/main/scala/com/example/sparkes/config/
  Cli.scala                                       Strict CLI parser and precedence helper
  PlannerConfig.scala                             Planner job configuration
  WriterConfig.scala                              Writer job configuration
src/main/scala/com/example/sparkes/model/
  IndexRule.scala                                 Stable rule-table row model
  ModuleStat.scala                                Per-module count model
  PlannerSettings.scala                           Thresholds and index naming/count policy
  PlanningResult.scala                            Applied/already-applied planning outcome
src/main/scala/com/example/sparkes/planner/
  Planner.scala                                   B/C allocation interface
  RuleFactory.scala                               Tier classification and Head rule creation
  GreedyPlanner.scala                             B exact least-load implementation
  SqlPlanner.scala                                C Spark SQL implementation
  SqlResourceLoader.scala                         Classpath/local/Hadoop SQL loading
  RuleStateService.scala                          init/daily transitions and idempotency
  RuleValidator.scala                             Shared final-rule validation
  RuleRepository.scala                            Spark table read/atomicity-boundary overwrite
  ModuleIndexPlanner.scala                        Planner Spark main class
src/main/scala/com/example/sparkes/writer/
  BackfillRange.scala                             batch-id to MD5 range calculation
  RouteResolver.scala                             DataFrame target-index/error routing
  Spark2Es.scala                                  Writer Spark main class
src/main/resources/sql/
  module-index-planner-c.sql                      C allocation query
sql/module_index_rule.sql                         Hive-compatible rule-table DDL
sql/elasticsearch/index_templates.json            ES 7.17 Mid/Tail template examples
sql/elasticsearch/alias_examples.json             Head/Mid/Tail alias examples
bin/module_index_planner.sh                       Planner spark-submit wrapper
bin/spark2es_daily.sh                             Daily writer spark-submit wrapper
bin/es_full_backfill.sh                           Sequential 128-batch runner and retry
src/test/scala/com/example/sparkes/...             Scala/Spark tests mirroring source packages
src/test/bash/es_full_backfill_test.sh             Fake spark-submit behavior tests
README.md                                         Build, configuration, operations, and safety guide
```

---

### Task 1: Maven Foundation and Strict Configuration

**Files:**

- Create: `pom.xml`
- Create: `.gitignore`
- Create: `conf/application-example.conf`
- Create: `src/main/scala/com/example/sparkes/config/Cli.scala`
- Create: `src/main/scala/com/example/sparkes/config/PlannerConfig.scala`
- Create: `src/main/scala/com/example/sparkes/config/WriterConfig.scala`
- Test: `src/test/scala/com/example/sparkes/config/CliSpec.scala`

**Interfaces:**

- Produces: `Cli.parse(args: Array[String]): Map[String,String]`.
- Produces: `Cli.value(name, parsed, env, default): String` with CLI > environment > default precedence.
- Produces: `PlannerConfig.from(args, env)` and `WriterConfig.from(args, env)`.
- Later tasks consume the exact case-class fields defined here.

- [ ] **Step 1: Write failing configuration tests**

```scala
class CliSpec extends AnyFunSuite {
  test("CLI overrides environment and default") {
    val args = Array("--source-table", "cli.source")
    assert(Cli.value("source-table", Cli.parse(args), Map("SOURCE_TABLE" -> "env.source"), "default.source") == "cli.source")
  }

  test("daily planner requires batch id") {
    val error = intercept[IllegalArgumentException] {
      PlannerConfig.from(Array("--mode", "daily"), Map.empty)
    }
    assert(error.getMessage.contains("batch-id"))
  }

  test("writer rejects backfill batch outside 0 to 127") {
    intercept[IllegalArgumentException] {
      WriterConfig.from(Array("--batch-id", "128"), Map.empty)
    }
  }
}
```

- [ ] **Step 2: Run the focused test and verify RED**

Run: `mvn -q -DwildcardSuites=com.example.sparkes.config.CliSpec test`

Expected: compilation fails because `Cli`, `PlannerConfig`, and `WriterConfig` do not exist.

- [ ] **Step 3: Add the Maven build**

Pin Java 8 bytecode, Scala `2.12.15`, Spark `3.3.2`, Elasticsearch-Hadoop `7.17.17`, and ScalaTest `3.2.18`; keep them as Maven properties so the deployment can change patch versions without editing dependency blocks. Mark Spark and ES-Hadoop dependencies `provided`; include ScalaTest and Spark SQL/Hive on the test classpath. Configure `scala-maven-plugin`, `scalatest-maven-plugin`, and `maven-shade-plugin`, with service-resource transformers and no bundled Spark/ES connector jars.

Use these artifact coordinates:

```xml
<dependency>
  <groupId>org.apache.spark</groupId>
  <artifactId>spark-sql_2.12</artifactId>
  <version>${spark.version}</version>
  <scope>provided</scope>
</dependency>
<dependency>
  <groupId>org.apache.spark</groupId>
  <artifactId>spark-hive_2.12</artifactId>
  <version>${spark.version}</version>
  <scope>provided</scope>
</dependency>
<dependency>
  <groupId>org.elasticsearch</groupId>
  <artifactId>elasticsearch-spark-30_2.12</artifactId>
  <version>${elasticsearch.version}</version>
  <scope>provided</scope>
</dependency>
```

- [ ] **Step 4: Implement strict parsing and typed configs**

Define:

```scala
final case class PlannerConfig(
  mode: String,
  plannerType: String,
  sourceTable: String,
  ruleTable: String,
  batchId: Option[String],
  where: Option[String],
  plannerSql: Option[String],
  allowReinitialize: Boolean
)

final case class WriterConfig(
  sourceTable: String,
  ruleTable: String,
  where: Option[String],
  batchId: Option[Int],
  dryRun: Boolean,
  writePartitions: Int,
  errorIndex: String,
  errorCountThreshold: Long,
  errorRatioThreshold: Double,
  esOptions: Map[String,String]
)
```

Reject duplicate flags, missing values, unknown `mode`/`planner-type`, malformed booleans, invalid table identifiers, invalid batch IDs, non-positive partitions, and thresholds outside their domains. Redact values whose normalized names contain `password`, `secret`, or `token` before logging.

- [ ] **Step 5: Add non-secret config and ignore rules**

Ignore `target/`, `.idea/`, `.vscode/`, `*.iml`, `logs/`, `*.log`, `.env`, and credential-named files. The example config must contain source/rule tables, Spark sizing, ES nodes/port/SSL/WAN/batch/timeout settings, but no username or password values.

- [ ] **Step 6: Run tests and commit**

Run: `mvn -q -DwildcardSuites=com.example.sparkes.config.CliSpec test`

Expected: all configuration tests pass.

```bash
git add pom.xml .gitignore conf src/main/scala/com/example/sparkes/config src/test/scala/com/example/sparkes/config
git commit -m "build: add Maven foundation and job configuration"
```

---

### Task 2: Rule Models, Classification, Validation, and B Greedy Planner

**Files:**

- Create: `src/main/scala/com/example/sparkes/model/IndexRule.scala`
- Create: `src/main/scala/com/example/sparkes/model/ModuleStat.scala`
- Create: `src/main/scala/com/example/sparkes/model/PlannerSettings.scala`
- Create: `src/main/scala/com/example/sparkes/model/PlanningResult.scala`
- Create: `src/main/scala/com/example/sparkes/planner/Planner.scala`
- Create: `src/main/scala/com/example/sparkes/planner/RuleFactory.scala`
- Create: `src/main/scala/com/example/sparkes/planner/GreedyPlanner.scala`
- Create: `src/main/scala/com/example/sparkes/planner/RuleValidator.scala`
- Test: `src/test/scala/com/example/sparkes/planner/GreedyPlannerSpec.scala`
- Test: `src/test/scala/com/example/sparkes/planner/RuleValidatorSpec.scala`

**Interfaces:**

- Produces: `Planner.allocate(newModules, existingRules, settings, now, batchId): Seq[IndexRule]`.
- Produces: `RuleFactory.classify(docCount, settings): String`.
- Produces: `RuleFactory.headRule(stat, settings, now, batchId): IndexRule`.
- Produces: `RuleValidator.validate(rules): Unit`.

- [ ] **Step 1: Write failing classification and greedy-allocation tests**

```scala
test("classification honors exact boundaries") {
  assert(RuleFactory.classify(19999999L, settings) == "TAIL")
  assert(RuleFactory.classify(20000000L, settings) == "MID")
  assert(RuleFactory.classify(100000000L, settings) == "MID")
  assert(RuleFactory.classify(100000001L, settings) == "HEAD")
}

test("greedy planner places descending modules on least loaded indexes deterministically") {
  val stats = Seq(ModuleStat("b", 60), ModuleStat("a", 60), ModuleStat("c", 40))
  val rules = new GreedyPlanner().allocate(stats, Seq.empty, settings.copy(midIndexCount = 2), instant, Some("d1"))
  assert(rules.map(r => r.moduleId -> r.targetIndex).toMap == Map(
    "a" -> "doc_meta_tail_000",
    "b" -> "doc_meta_tail_001",
    "c" -> "doc_meta_tail_000"
  ))
}
```

Use test settings with small thresholds so the fixture modules exercise the intended tier without huge counts.

- [ ] **Step 2: Run planner tests and verify RED**

Run: `mvn -q -DwildcardSuites=com.example.sparkes.planner.GreedyPlannerSpec test`

Expected: compilation fails because planner types do not exist.

- [ ] **Step 3: Implement immutable models and settings**

```scala
final case class ModuleStat(moduleId: String, docCount: Long)

final case class IndexRule(
  moduleId: String,
  tier: String,
  targetIndex: String,
  indexPrefix: String,
  bucketCount: Int,
  docCount: Long,
  lastBatchId: Option[String],
  enabled: Boolean,
  createdAt: Timestamp,
  updatedAt: Timestamp
)

final case class PlannerSettings(
  tailUpperExclusive: Long = 20000000L,
  midUpperInclusive: Long = 100000000L,
  hugeHeadThresholdExclusive: Long = 500000000L,
  docsPerHeadBucket: Long = 500000000L,
  midIndexCount: Int = 8,
  tailIndexCount: Int = 4,
  indexRoot: String = "doc_meta"
)
```

Add `PlanningStatus` values `Applied` and `AlreadyApplied`, and `PlanningResult(rules, status)`.

- [ ] **Step 4: Implement B allocation**

The planner first creates Head rules through `RuleFactory`. For each shared tier, seed a `TreeSet[(Long,String)]` with every configured physical index and its sum from existing rules. Sort new stats by `(-docCount, moduleId)`, remove the least-loaded `(load,index)`, assign the module, and reinsert `(load + docCount,index)`.

For huge Head modules calculate:

```scala
val bucketCount = math.max(2, math.ceil(stat.docCount.toDouble / settings.docsPerHeadBucket).toInt)
```

Set `targetIndex` empty only for huge Head rules; set `indexPrefix` and `bucketCount > 1` instead.

- [ ] **Step 5: Write and implement validation tests**

Test duplicate modules, invalid tier, negative counts, illegal uppercase index names, a normal rule without `targetIndex`, and a bucketed Head without `indexPrefix`. Implement `RuleValidator.validate` to aggregate all violations into one `IllegalArgumentException` message.

- [ ] **Step 6: Run tests and commit**

Run: `mvn -q -DwildcardSuites='com.example.sparkes.planner.*Spec' test`

Expected: planner and validator suites pass.

```bash
git add src/main/scala/com/example/sparkes/model src/main/scala/com/example/sparkes/planner src/test/scala/com/example/sparkes/planner
git commit -m "feat: add stable rule model and greedy planner"
```

---

### Task 3: Init/Daily State Transitions and Batch Idempotency

**Files:**

- Create: `src/main/scala/com/example/sparkes/planner/RuleStateService.scala`
- Test: `src/test/scala/com/example/sparkes/planner/RuleStateServiceSpec.scala`

**Interfaces:**

- Consumes: `Planner.allocate`, `IndexRule`, `ModuleStat`, `PlanningResult`, and `RuleValidator` from Task 2.
- Produces: `RuleStateService.plan(config, stats, existing, planner, settings, now): PlanningResult`.

- [ ] **Step 1: Write failing init/daily tests**

Cover these exact cases:

```scala
test("init rejects a non-empty rule table without allow-reinitialize")
test("daily rejects an empty rule table")
test("daily adds increments but preserves every routing field")
test("daily allocates only modules absent from existing rules")
test("daily returns AlreadyApplied when every current module has the batch id")
test("daily rejects partially applied current modules")
```

For routing preservation, assert equality of `tier`, `targetIndex`, `indexPrefix`, `bucketCount`, `enabled`, and `createdAt`, while `docCount`, `lastBatchId`, and `updatedAt` change.

- [ ] **Step 2: Run the suite and verify RED**

Run: `mvn -q -DwildcardSuites=com.example.sparkes.planner.RuleStateServiceSpec test`

Expected: compilation fails because `RuleStateService` does not exist.

- [ ] **Step 3: Implement init transitions**

For `init`, reject existing rules unless `allowReinitialize` is true; reject blank module IDs and negative counts; pass all source stats to the selected planner; validate the complete output; return `Applied`.

- [ ] **Step 4: Implement daily transitions**

Resolve `batchId` from the validated config. Inspect only source module IDs that already have a rule:

```scala
val markers = matchedExisting.map(_.lastBatchId.contains(batchId))
if (stats.nonEmpty && matchedExisting.size == stats.size && markers.forall(identity)) AlreadyApplied
else if (markers.exists(identity)) throw new IllegalStateException("partially applied batch")
else applyIncrementAndAllocateNew()
```

When applying, add each incoming count to its existing rule and set its `lastBatchId`; allocate absent modules through the planner with the same batch ID; combine with untouched existing rules; validate the full result.

- [ ] **Step 5: Run tests and commit**

Run: `mvn -q -DwildcardSuites=com.example.sparkes.planner.RuleStateServiceSpec test`

Expected: all six transition tests pass.

```bash
git add src/main/scala/com/example/sparkes/planner/RuleStateService.scala src/test/scala/com/example/sparkes/planner/RuleStateServiceSpec.scala
git commit -m "feat: add idempotent init and daily rule transitions"
```

---

### Task 4: C SQL Planner with Classpath and External SQL Loading

**Files:**

- Create: `src/main/scala/com/example/sparkes/planner/SqlResourceLoader.scala`
- Create: `src/main/scala/com/example/sparkes/planner/SqlPlanner.scala`
- Create: `src/main/resources/sql/module-index-planner-c.sql`
- Test: `src/test/resources/sql/custom-planner.sql`
- Test: `src/test/scala/com/example/sparkes/planner/SqlPlannerSpec.scala`

**Interfaces:**

- Consumes: the Task 2 `Planner` interface.
- Produces: `SqlResourceLoader.load(spark, uri): String`.
- Produces: `SqlPlanner(spark, sqlUri).allocate(...)` returning the same `Seq[IndexRule]` schema as B.

- [ ] **Step 1: Write failing SQL loader and allocation tests**

```scala
test("loads bundled SQL when URI is absent")
test("loads an external local SQL file")
test("round-robin SQL allocation is deterministic")
test("rejects SQL output with a missing required column")
```

Use a local Spark session and two configured Tail indexes. Assert modules sorted by `doc_count DESC, module_id ASC` map to `tail_000`, `tail_001`, `tail_000`.

- [ ] **Step 2: Run the suite and verify RED**

Run: `mvn -q -DwildcardSuites=com.example.sparkes.planner.SqlPlannerSpec test`

Expected: compilation fails because SQL planner classes do not exist.

- [ ] **Step 3: Implement the SQL resource loader**

If `uri` is absent, read `/sql/module-index-planner-c.sql` through the class loader using UTF-8. For a provided URI, resolve it through Hadoop `Path.getFileSystem(spark.sparkContext.hadoopConfiguration)` and read UTF-8. Always close streams and reject an empty script.

- [ ] **Step 4: Implement C SQL allocation**

Register new shared-tier stats as `planner_new_modules`. Set only numeric and validated identifier substitutions. The bundled query must return:

```sql
WITH ranked AS (
  SELECT module_id, doc_count, tier,
         row_number() OVER (PARTITION BY tier ORDER BY doc_count DESC, module_id ASC) - 1 AS rn
  FROM planner_new_modules
)
SELECT module_id, doc_count, tier,
       CASE tier
         WHEN 'MID' THEN format_string('%s_mid_%03d', '${index_root}', pmod(rn, ${mid_index_count}))
         WHEN 'TAIL' THEN format_string('%s_tail_%03d', '${index_root}', pmod(rn, ${tail_index_count}))
       END AS target_index
FROM ranked
```

Construct full `IndexRule` objects in Scala so timestamps, batch IDs, enabled state, and Head behavior remain shared with B. Validate the returned DataFrame has exactly the required names and compatible types before collecting it.

- [ ] **Step 5: Run B and C suites together and commit**

Run: `mvn -q -DwildcardSuites='com.example.sparkes.planner.GreedyPlannerSpec,com.example.sparkes.planner.SqlPlannerSpec,com.example.sparkes.planner.RuleStateServiceSpec' test`

Expected: B, C, and state semantics pass together.

```bash
git add src/main/scala/com/example/sparkes/planner/SqlPlanner.scala src/main/scala/com/example/sparkes/planner/SqlResourceLoader.scala src/main/resources/sql src/test/resources/sql src/test/scala/com/example/sparkes/planner/SqlPlannerSpec.scala
git commit -m "feat: add SQL planner strategy and external query support"
```

---

### Task 5: Spark Rule Repository and ModuleIndexPlanner Main

**Files:**

- Create: `src/main/scala/com/example/sparkes/planner/RuleRepository.scala`
- Create: `src/main/scala/com/example/sparkes/planner/ModuleIndexPlanner.scala`
- Create: `sql/module_index_rule.sql`
- Test: `src/test/scala/com/example/sparkes/planner/RuleRepositorySpec.scala`
- Test: `src/test/scala/com/example/sparkes/planner/ModuleIndexPlannerSpec.scala`

**Interfaces:**

- Produces: `RuleRepository.existsAndNonEmpty: Boolean`, `load(): Seq[IndexRule]`, and `overwrite(rules): Unit`.
- Produces: `ModuleIndexPlanner.run(spark, config, env): PlanningResult` for testability; `main` creates/stops Spark.

- [ ] **Step 1: Write failing local-Spark integration tests**

Create temporary Hive tables and test:

```scala
test("repository round-trips every module_index_rule field")
test("greedy init writes a complete rule table")
test("sql init writes the common rule schema")
test("already-applied daily does not overwrite the table")
test("failed validation leaves the previous table readable")
```

- [ ] **Step 2: Run integration tests and verify RED**

Run: `mvn -q -DwildcardSuites='com.example.sparkes.planner.RuleRepositorySpec,com.example.sparkes.planner.ModuleIndexPlannerSpec' test`

Expected: compilation fails because repository and main class do not exist.

- [ ] **Step 3: Implement repository schema conversion**

Read/write columns in this exact order:

```text
module_id,tier,target_index,index_prefix,bucket_count,doc_count,
last_batch_id,enabled,created_at,updated_at
```

Before overwrite, materialize and validate the complete rule sequence, then use DataFrame `SaveMode.Overwrite` with the destination table. Do not claim catalog-level atomic replacement: validation failures occur before the write, while storage/catalog failures are surfaced and require restoring the table from the platform's trusted snapshot or backup.

- [ ] **Step 4: Implement the planner entry point**

Read `sourceTable`, apply the validated optional filter, and compute:

```scala
source.filter(col("module_id").isNotNull)
  .groupBy(col("module_id").cast("string"))
  .agg(count(lit(1)).as("doc_count"))
```

Select `GreedyPlanner` or `SqlPlanner`, call `RuleStateService`, and overwrite only when status is `Applied`. Log counts by tier and target index without logging secrets.

- [ ] **Step 5: Add rule-table DDL**

Provide a Hive-compatible `CREATE TABLE IF NOT EXISTS` statement with the exact ten fields and comments. Do not add version/history tables.

- [ ] **Step 6: Run integration tests and commit**

Run: `mvn -q -DwildcardSuites='com.example.sparkes.planner.RuleRepositorySpec,com.example.sparkes.planner.ModuleIndexPlannerSpec' test`

Expected: all repository and entry-point tests pass.

```bash
git add src/main/scala/com/example/sparkes/planner/RuleRepository.scala src/main/scala/com/example/sparkes/planner/ModuleIndexPlanner.scala sql/module_index_rule.sql src/test/scala/com/example/sparkes/planner
git commit -m "feat: add Spark rule planning job"
```

---

### Task 6: Spark2Es Routing, Error Split, and Dynamic ES Writing

**Files:**

- Create: `src/main/scala/com/example/sparkes/writer/BackfillRange.scala`
- Create: `src/main/scala/com/example/sparkes/writer/RouteResolver.scala`
- Create: `src/main/scala/com/example/sparkes/writer/Spark2Es.scala`
- Test: `src/test/scala/com/example/sparkes/writer/BackfillRangeSpec.scala`
- Test: `src/test/scala/com/example/sparkes/writer/RouteResolverSpec.scala`
- Test: `src/test/scala/com/example/sparkes/writer/Spark2EsSpec.scala`

**Interfaces:**

- Produces: `BackfillRange.forBatch(batchId): BackfillRange(start,end)`.
- Produces: `RouteResolver.resolve(source, rules, batchLabel): RoutedData(businessRows,errorRows)`.
- Produces: `Spark2Es.run(spark, config): WriteSummary`; ES side effects are behind `EsSink` so tests use a recording sink.

- [ ] **Step 1: Write failing Hash range tests**

```scala
assert(BackfillRange.forBatch(0) == BackfillRange("0000", "01ff"))
assert(BackfillRange.forBatch(1) == BackfillRange("0200", "03ff"))
assert(BackfillRange.forBatch(127) == BackfillRange("fe00", "ffff"))
intercept[IllegalArgumentException](BackfillRange.forBatch(128))
```

- [ ] **Step 2: Write failing routing tests**

Use a local DataFrame to cover:

- Mid/Tail and normal Head use `target_index`.
- Huge Head uses `pmod(xxhash64(doc_id), bucket_count)` and a zero-padded three-digit suffix.
- Missing/disabled/invalid rules become error rows.
- Blank `doc_id` becomes an error row.
- Valid business rows retain `es_target_index` until connector invocation.

- [ ] **Step 3: Run writer suites and verify RED**

Run: `mvn -q -DwildcardSuites='com.example.sparkes.writer.*Spec' test`

Expected: compilation fails because writer classes do not exist.

- [ ] **Step 4: Implement backfill filtering and routing**

Apply the batch predicate before the broadcast join:

```scala
substring(md5(col("doc_id").cast("string")), 1, 4)
  .between(lit(range.start), lit(range.end))
```

Broadcast enabled rules, preserve original source columns, compute the physical target, and add `error_reason`, `job_batch_id`, and `error_at` only to error rows.

- [ ] **Step 5: Implement threshold evaluation and ES sinks**

Count total/errors before writing. Fail before any sink call when:

```scala
errorCount > config.errorCountThreshold ||
(totalCount > 0 && errorCount.toDouble / totalCount > config.errorRatioThreshold)
```

In Dry Run, write nothing and return per-index/error aggregates. Otherwise write error rows to the fixed error index and business rows through:

```scala
businessRows
  .repartition(config.writePartitions, col("es_target_index"))
  .saveToEs("{es_target_index}", config.esOptions ++ Map(
    "es.mapping.id" -> "doc_id",
    "es.write.operation" -> "index",
    "es.mapping.exclude" -> "es_target_index"
  ))
```

Reject user-supplied ES options that attempt to override those three fixed safety settings.

- [ ] **Step 6: Run writer tests and commit**

Run: `mvn -q -DwildcardSuites='com.example.sparkes.writer.*Spec' test`

Expected: all Hash, routing, threshold, Dry Run, and recording-sink assertions pass.

```bash
git add src/main/scala/com/example/sparkes/writer src/test/scala/com/example/sparkes/writer
git commit -m "feat: add validated dynamic Elasticsearch writer"
```

---

### Task 7: Spark Submit Wrappers and Sequential Backfill Retry

**Files:**

- Create: `bin/module_index_planner.sh`
- Create: `bin/spark2es_daily.sh`
- Create: `bin/es_full_backfill.sh`
- Create: `src/test/bash/es_full_backfill_test.sh`

**Interfaces:**

- Consumes: Task 5 and Task 6 main class names and flags.
- Produces: executable scripts with CLI > environment > default precedence.

- [ ] **Step 1: Write the fake spark-submit test harness**

The test must create a temporary fake executable that appends received arguments to a log and exits nonzero for IDs listed in `FAIL_BATCHES`. Assert:

```text
no --batch-id       => first pass contains exactly 0..127
--batch-id 35       => exactly one first-pass invocation for 35
failure at 2 and 9  => 3 is still attempted and 2/9 are retried after 127
retry still fails   => script exits nonzero and prints final failed IDs
CLI value           => overrides matching environment value
```

- [ ] **Step 2: Run the shell test and verify RED**

Run: `bash src/test/bash/es_full_backfill_test.sh`

Expected: failure because `bin/es_full_backfill.sh` does not exist.

- [ ] **Step 3: Implement common wrapper behavior**

Use Bash arrays for `spark-submit` arguments, quote every expansion, reject unknown flags, validate numeric values, create log directories safely, and never use `eval`. Defaults must be visible in `--help` output.

- [ ] **Step 4: Implement sequential backfill and one retry pass**

Use one first-pass loop and one retry loop. Store failed IDs in an array, keep separate `batch-<id>-attempt-<n>.log` files, and stream output with `tee` while preserving the Spark exit status through `PIPESTATUS[0]`. Return zero only when every requested batch succeeds after at most one retry.

- [ ] **Step 5: Run syntax/tests and commit**

Run:

```bash
bash -n bin/module_index_planner.sh
bash -n bin/spark2es_daily.sh
bash -n bin/es_full_backfill.sh
bash src/test/bash/es_full_backfill_test.sh
```

Expected: syntax checks and all fake-submit scenarios pass.

```bash
git add bin src/test/bash
git commit -m "feat: add planner daily and backfill runners"
```

---

### Task 8: Elasticsearch Examples and Operations Documentation

**Files:**

- Create: `sql/elasticsearch/index_templates.json`
- Create: `sql/elasticsearch/alias_examples.json`
- Create: `README.md`
- Test: `src/test/bash/assets_test.sh`

**Interfaces:**

- Consumes: every public CLI and default established in Tasks 1–7.
- Produces: copyable ES 7.17 requests and end-to-end operator instructions.

- [ ] **Step 1: Write failing asset checks**

The test must parse every JSON request body with an available JSON parser, assert Mid has 5 primary shards and Tail has 2, assert both have one replica, and check README contains commands for `init`, `daily`, `greedy`, `sql`, Dry Run, one backfill batch, all 128 batches, and Maven tests.

- [ ] **Step 2: Run asset checks and verify RED**

Run: `bash src/test/bash/assets_test.sh`

Expected: failure because the JSON and README files do not exist.

- [ ] **Step 3: Add ES 7.17 request examples**

Add composable templates for `doc_meta_mid_*` and `doc_meta_tail_*`, both with `refresh_interval=30s` and placeholder business mappings limited to `module_id`/`doc_id` keyword examples. Add alias actions for a filtered shared index, an independent Head index, and a multi-index huge Head alias. Label every endpoint and body so the file can be pasted into Kibana Dev Tools without automatic execution.

- [ ] **Step 4: Write README operations guide**

Document architecture, rule schema, configuration precedence, build artifact, exact main classes, planner B/C trade-offs, init/daily commands, external SQL URI, Dry Run, daily writing, source Hash partition warning, full/single-batch backfill, failure logs, error thresholds, alias workflow, module migration procedure, shard sizing, credential injection, tests, and rollback limitations.

- [ ] **Step 5: Run asset tests and commit**

Run: `bash src/test/bash/assets_test.sh`

Expected: all JSON/default/README assertions pass.

```bash
git add sql/elasticsearch README.md src/test/bash/assets_test.sh
git commit -m "docs: add Elasticsearch assets and operations guide"
```

---

### Task 9: Full Verification and Release-Ready Git State

**Files:**

- Modify only files implicated by verification failures.

**Interfaces:**

- Consumes: all prior tasks.
- Produces: a clean, tested repository with no untracked build or secret artifacts.

- [ ] **Step 1: Run all available automated verification**

Run:

```bash
mvn clean test
bash src/test/bash/es_full_backfill_test.sh
bash src/test/bash/assets_test.sh
bash -n bin/module_index_planner.sh bin/spark2es_daily.sh bin/es_full_backfill.sh
```

Expected: every available command exits 0. If Maven is unavailable, record the exact missing executable and still run all Bash/static checks.

- [ ] **Step 2: Inspect build and dependency metadata**

Run:

```bash
mvn -q help:evaluate -Dexpression=project.version -DforceStdout
mvn -q dependency:tree
jar tf target/spark-es-toolkit-*-shaded.jar
```

Expected: the shaded JAR contains project classes/resources, excludes Spark and ES-Hadoop implementation classes, and exposes the C planner SQL resource.

- [ ] **Step 3: Run repository hygiene checks**

Run:

```bash
git diff --check
git status --short
git log --oneline --decorate -10
rg -n -i '(password|secret|token)\s*[=:]\s*[^$<{[:space:]]+' --glob '!docs/superpowers/**' .
```

Expected: no whitespace errors, no credentials, no unexpected untracked files, and a readable sequence of focused commits.

- [ ] **Step 4: Commit only verification fixes if required**

If verification required source changes, rerun the failing command plus the full relevant suite, then commit only those fixes:

Stage only the concrete paths reported by `git status --short`, chosen from `pom.xml`, `bin/`, `conf/`, `sql/`, `src/main/`, `src/test/`, and `README.md`, then commit:

```bash
git commit -m "fix: resolve final verification findings"
```

If no files changed, do not create an empty commit.

- [ ] **Step 5: Prepare the completion report**

Report the project path, major entry points, exact test commands/results, Maven artifact path when built, Git commit range, and any verification that could not run in the local environment. Do not claim Spark-cluster or Elasticsearch-cluster validation unless those systems were actually exercised.
