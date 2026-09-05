# Spark–ES 工具集实施计划

> **供智能代理执行：** 必须使用 `superpowers:subagent-driven-development`（推荐）或 `superpowers:executing-plans` 子技能，逐项实施本计划。各步骤使用复选框（`- [ ]`）语法跟踪状态。

**目标：** 构建一个 Maven/Scala 项目，可使用 B 版贪心规划器或 C 版 SQL 规划器生成稳定的模块到索引规则，并将日增量及全量回填 Spark 数据安全地路由到 Elasticsearch 7.17。

**架构：** 生成一个包含两个 Spark 入口的 JAR。`ModuleIndexPlanner` 管理 `module_index_rule` 状态表，并把新模块的分配委托给 `Planner` 策略；`Spark2Es` 消费固定的规则快照，通过 ES-Hadoop 写入业务数据和错误数据。在可行范围内，纯分配与状态转换逻辑不依赖 Spark；Spark 适配层负责表读写、SQL 执行、DataFrame 路由和连接器调用。

**技术栈：** Scala 2.12、Apache Spark 3.x SQL/Hive、Maven、ScalaTest、Elasticsearch-Hadoop `elasticsearch-spark-30_2.12` 7.17.x、Bash。

**设计说明：** `docs/superpowers/specs/2026-09-04-spark-es-toolkit-design.md`

## 全局约束

- 只构建一个 Maven 模块和一个可部署 JAR。
- 使用根包名 `com.example.sparkes`。
- 面向 Scala 2.12 和 Spark 3.x 编译。
- 使用 Elasticsearch 7.17 和 `elasticsearch-spark-30_2.12:7.17.x`。
- 默认规划器为 B（`greedy`）；可通过 `--planner-type sql` 选择 C（`sql`）。
- B 与 C 共用规则 schema、状态转换语义、校验和持久化逻辑。
- Daily 模式绝不自动修改已有模块的路由字段。
- `daily` 必须提供 `batch_id`；重复应用同一批次不得重复累计数量。
- Spark 通过 `{es_target_index}` 写入物理索引，使用 `_id=doc_id` 和 `es.write.operation=index`。
- 不自动创建/删除生产索引、迁移模块、切换 alias 或存储凭据。
- 所有包含行为的任务都采用 TDD，每个可独立测试的交付物单独提交。

## 文件结构说明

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

### 任务 1：Maven 基础与严格配置

**文件：**

- 新建：`pom.xml`
- 新建：`.gitignore`
- 新建：`conf/application-example.conf`
- 新建：`src/main/scala/com/example/sparkes/config/Cli.scala`
- 新建：`src/main/scala/com/example/sparkes/config/PlannerConfig.scala`
- 新建：`src/main/scala/com/example/sparkes/config/WriterConfig.scala`
- 测试：`src/test/scala/com/example/sparkes/config/CliSpec.scala`

**接口：**

- 产出：`Cli.parse(args: Array[String]): Map[String,String]`。
- 产出：`Cli.value(name, parsed, env, default): String`，优先级为 CLI > 环境变量 > 默认值。
- 产出：`PlannerConfig.from(args, env)` 和 `WriterConfig.from(args, env)`。
- 后续任务直接使用此处定义的 case class 字段。

- [ ] **步骤 1：编写失败的配置测试**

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

- [ ] **步骤 2：运行定向测试并确认 RED**

运行：`mvn -q -DwildcardSuites=com.example.sparkes.config.CliSpec test`

预期：由于 `Cli`、`PlannerConfig` 和 `WriterConfig` 尚不存在，编译失败。

- [ ] **步骤 3：添加 Maven 构建**

固定 Java 8 字节码、Scala `2.12.15`、Spark `3.3.2`、Elasticsearch-Hadoop `7.17.17` 和 ScalaTest `3.2.18`；将版本保留为 Maven 属性，方便部署方无需修改依赖块即可调整补丁版本。将 Spark 和 ES-Hadoop 依赖标记为 `provided`；测试 classpath 包含 ScalaTest 和 Spark SQL/Hive。配置 `scala-maven-plugin`、`scalatest-maven-plugin` 和 `maven-shade-plugin`，添加 service resource transformer，不把 Spark/ES 连接器 JAR 打入包中。

使用以下 artifact 坐标：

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

- [ ] **步骤 4：实现严格解析和类型化配置**

定义：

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

拒绝重复参数、缺失值、未知 `mode`/`planner-type`、格式错误的布尔值、非法表标识符、非法批次 ID、非正分区数以及超出取值范围的阈值。记录日志前，对规范化名称中包含 `password`、`secret` 或 `token` 的参数值进行脱敏。

- [ ] **步骤 5：添加无密钥配置和忽略规则**

忽略 `target/`、`.idea/`、`.vscode/`、`*.iml`、`logs/`、`*.log`、`.env` 和以凭据命名的文件。示例配置必须包含源表/规则表、Spark 资源规格、ES 节点/端口/SSL/WAN/批次/超时设置，但不能包含用户名或密码值。

- [ ] **步骤 6：运行测试并提交**

运行：`mvn -q -DwildcardSuites=com.example.sparkes.config.CliSpec test`

预期：所有配置测试通过。

```bash
git add pom.xml .gitignore conf src/main/scala/com/example/sparkes/config src/test/scala/com/example/sparkes/config
git commit -m "build: add Maven foundation and job configuration"
```

---

### 任务 2：规则模型、分类、校验与 B 版贪心规划器

**文件：**

- 新建：`src/main/scala/com/example/sparkes/model/IndexRule.scala`
- 新建：`src/main/scala/com/example/sparkes/model/ModuleStat.scala`
- 新建：`src/main/scala/com/example/sparkes/model/PlannerSettings.scala`
- 新建：`src/main/scala/com/example/sparkes/model/PlanningResult.scala`
- 新建：`src/main/scala/com/example/sparkes/planner/Planner.scala`
- 新建：`src/main/scala/com/example/sparkes/planner/RuleFactory.scala`
- 新建：`src/main/scala/com/example/sparkes/planner/GreedyPlanner.scala`
- 新建：`src/main/scala/com/example/sparkes/planner/RuleValidator.scala`
- 测试：`src/test/scala/com/example/sparkes/planner/GreedyPlannerSpec.scala`
- 测试：`src/test/scala/com/example/sparkes/planner/RuleValidatorSpec.scala`

**接口：**

- 产出：`Planner.allocate(newModules, existingRules, settings, now, batchId): Seq[IndexRule]`。
- 产出：`RuleFactory.classify(docCount, settings): String`。
- 产出：`RuleFactory.headRule(stat, settings, now, batchId): IndexRule`。
- 产出：`RuleValidator.validate(rules): Unit`。

- [ ] **步骤 1：编写失败的分类与贪心分配测试**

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

测试使用较小阈值，使 fixture 模块无需巨大计数也能覆盖目标层级。

- [ ] **步骤 2：运行规划器测试并确认 RED**

运行：`mvn -q -DwildcardSuites=com.example.sparkes.planner.GreedyPlannerSpec test`

预期：由于规划器类型尚不存在，编译失败。

- [ ] **步骤 3：实现不可变模型与设置**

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

添加 `PlanningStatus` 的 `Applied`、`AlreadyApplied` 值，以及 `PlanningResult(rules, status)`。

- [ ] **步骤 4：实现 B 版分配**

规划器首先通过 `RuleFactory` 创建 Head 规则。对每个共享层级，以所有已配置物理索引及其已有规则总负载初始化 `TreeSet[(Long,String)]`。按 `(-docCount, moduleId)` 对新统计排序，取出负载最低的 `(load,index)`，分配模块后重新插入 `(load + docCount,index)`。

超大 Head 模块按以下方式计算：

```scala
val bucketCount = math.max(2, math.ceil(stat.docCount.toDouble / settings.docsPerHeadBucket).toInt)
```

仅超大 Head 规则允许 `targetIndex` 为空；此时改为设置 `indexPrefix` 和 `bucketCount > 1`。

- [ ] **步骤 5：编写并实现校验测试**

测试重复模块、非法层级、负计数、含大写字符的非法索引名、缺少 `targetIndex` 的普通规则，以及缺少 `indexPrefix` 的分桶 Head。实现 `RuleValidator.validate`，把所有违规项汇总到一条 `IllegalArgumentException` 消息中。

- [ ] **步骤 6：运行测试并提交**

运行：`mvn -q -DwildcardSuites='com.example.sparkes.planner.*Spec' test`

预期：规划器和校验器测试套件通过。

```bash
git add src/main/scala/com/example/sparkes/model src/main/scala/com/example/sparkes/planner src/test/scala/com/example/sparkes/planner
git commit -m "feat: add stable rule model and greedy planner"
```

---

### 任务 3：Init/Daily 状态转换与批次幂等

**文件：**

- 新建：`src/main/scala/com/example/sparkes/planner/RuleStateService.scala`
- 测试：`src/test/scala/com/example/sparkes/planner/RuleStateServiceSpec.scala`

**接口：**

- 使用：任务 2 的 `Planner.allocate`、`IndexRule`、`ModuleStat`、`PlanningResult` 和 `RuleValidator`。
- 产出：`RuleStateService.plan(config, stats, existing, planner, settings, now): PlanningResult`。

- [ ] **步骤 1：编写失败的 init/daily 测试**

覆盖以下明确场景：

```scala
test("init rejects a non-empty rule table without allow-reinitialize")
test("daily rejects an empty rule table")
test("daily adds increments but preserves every routing field")
test("daily allocates only modules absent from existing rules")
test("daily returns AlreadyApplied when every current module has the batch id")
test("daily rejects partially applied current modules")
```

验证路由保持时，断言 `tier`、`targetIndex`、`indexPrefix`、`bucketCount`、`enabled` 和 `createdAt` 相等，同时确认 `docCount`、`lastBatchId` 和 `updatedAt` 发生变化。

- [ ] **步骤 2：运行测试套件并确认 RED**

运行：`mvn -q -DwildcardSuites=com.example.sparkes.planner.RuleStateServiceSpec test`

预期：由于 `RuleStateService` 尚不存在，编译失败。

- [ ] **步骤 3：实现 init 转换**

执行 `init` 时，除非 `allowReinitialize` 为 true，否则拒绝已有规则；拒绝空模块 ID 和负计数；将所有源统计交给选中的规划器；校验完整输出并返回 `Applied`。

- [ ] **步骤 4：实现 daily 转换**

从已校验配置中取得 `batchId`。只检查源数据中已经存在规则的模块 ID：

```scala
val markers = matchedExisting.map(_.lastBatchId.contains(batchId))
if (stats.nonEmpty && matchedExisting.size == stats.size && markers.forall(identity)) AlreadyApplied
else if (markers.exists(identity)) throw new IllegalStateException("partially applied batch")
else applyIncrementAndAllocateNew()
```

应用批次时，将每个增量计数加入已有规则并设置其 `lastBatchId`；使用相同批次 ID 通过规划器分配尚无规则的模块；与未变化的已有规则合并并校验完整结果。

- [ ] **步骤 5：运行测试并提交**

运行：`mvn -q -DwildcardSuites=com.example.sparkes.planner.RuleStateServiceSpec test`

预期：六个状态转换测试全部通过。

```bash
git add src/main/scala/com/example/sparkes/planner/RuleStateService.scala src/test/scala/com/example/sparkes/planner/RuleStateServiceSpec.scala
git commit -m "feat: add idempotent init and daily rule transitions"
```

---

### 任务 4：支持 Classpath 与外部 SQL 加载的 C 版 SQL 规划器

**文件：**

- 新建：`src/main/scala/com/example/sparkes/planner/SqlResourceLoader.scala`
- 新建：`src/main/scala/com/example/sparkes/planner/SqlPlanner.scala`
- 新建：`src/main/resources/sql/module-index-planner-c.sql`
- 测试：`src/test/resources/sql/custom-planner.sql`
- 测试：`src/test/scala/com/example/sparkes/planner/SqlPlannerSpec.scala`

**接口：**

- 使用：任务 2 的 `Planner` 接口。
- 产出：`SqlResourceLoader.load(spark, uri): String`。
- 产出：`SqlPlanner(spark, sqlUri).allocate(...)`，返回与 B 版相同 schema 的 `Seq[IndexRule]`。

- [ ] **步骤 1：编写失败的 SQL 加载与分配测试**

```scala
test("loads bundled SQL when URI is absent")
test("loads an external local SQL file")
test("round-robin SQL allocation is deterministic")
test("rejects SQL output with a missing required column")
```

使用本地 Spark Session 和两个已配置的 Tail 索引。断言按 `doc_count DESC, module_id ASC` 排序后的模块依次映射到 `tail_000`、`tail_001`、`tail_000`。

- [ ] **步骤 2：运行测试套件并确认 RED**

运行：`mvn -q -DwildcardSuites=com.example.sparkes.planner.SqlPlannerSpec test`

预期：由于 SQL 规划器类尚不存在，编译失败。

- [ ] **步骤 3：实现 SQL 资源加载器**

如果未提供 `uri`，通过 class loader 以 UTF-8 读取 `/sql/module-index-planner-c.sql`。如果提供 URI，则通过 Hadoop `Path.getFileSystem(spark.sparkContext.hadoopConfiguration)` 解析并以 UTF-8 读取。始终关闭输入流并拒绝空脚本。

- [ ] **步骤 4：实现 C 版 SQL 分配**

将新的共享层级统计注册为 `planner_new_modules`。只设置数值型以及通过校验的标识符替换参数。内置查询必须返回：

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

在 Scala 中构造完整 `IndexRule` 对象，使时间戳、批次 ID、启用状态和 Head 行为与 B 版保持一致。收集结果前，校验返回的 DataFrame 是否严格包含要求的字段名和兼容类型。

- [ ] **步骤 5：同时运行 B/C 测试套件并提交**

运行：`mvn -q -DwildcardSuites='com.example.sparkes.planner.GreedyPlannerSpec,com.example.sparkes.planner.SqlPlannerSpec,com.example.sparkes.planner.RuleStateServiceSpec' test`

预期：B、C 及状态语义测试全部通过。

```bash
git add src/main/scala/com/example/sparkes/planner/SqlPlanner.scala src/main/scala/com/example/sparkes/planner/SqlResourceLoader.scala src/main/resources/sql src/test/resources/sql src/test/scala/com/example/sparkes/planner/SqlPlannerSpec.scala
git commit -m "feat: add SQL planner strategy and external query support"
```

---

### 任务 5：Spark 规则仓库与 ModuleIndexPlanner 主类

**文件：**

- 新建：`src/main/scala/com/example/sparkes/planner/RuleRepository.scala`
- 新建：`src/main/scala/com/example/sparkes/planner/ModuleIndexPlanner.scala`
- 新建：`sql/module_index_rule.sql`
- 测试：`src/test/scala/com/example/sparkes/planner/RuleRepositorySpec.scala`
- 测试：`src/test/scala/com/example/sparkes/planner/ModuleIndexPlannerSpec.scala`

**接口：**

- 产出：`RuleRepository.existsAndNonEmpty: Boolean`、`load(): Seq[IndexRule]` 和 `overwrite(rules): Unit`。
- 产出：便于测试的 `ModuleIndexPlanner.run(spark, config, env): PlanningResult`；`main` 负责创建/停止 Spark。

- [ ] **步骤 1：编写失败的本地 Spark 集成测试**

创建临时 Hive 表并测试：

```scala
test("repository round-trips every module_index_rule field")
test("greedy init writes a complete rule table")
test("sql init writes the common rule schema")
test("already-applied daily does not overwrite the table")
test("failed validation leaves the previous table readable")
```

- [ ] **步骤 2：运行集成测试并确认 RED**

运行：`mvn -q -DwildcardSuites='com.example.sparkes.planner.RuleRepositorySpec,com.example.sparkes.planner.ModuleIndexPlannerSpec' test`

预期：由于仓库类和主类尚不存在，编译失败。

- [ ] **步骤 3：实现仓库 schema 转换**

严格按以下顺序读写字段：

```text
module_id,tier,target_index,index_prefix,bucket_count,doc_count,
last_batch_id,enabled,created_at,updated_at
```

覆盖写入前，先物化并校验完整规则序列，再对目标表使用 DataFrame `SaveMode.Overwrite`。不得宣称 catalog 级原子替换：校验失败发生在写入前；存储/catalog 故障会直接抛出，需从平台可信快照或备份恢复规则表。

- [ ] **步骤 4：实现规划器入口**

读取 `sourceTable`，应用已校验的可选过滤条件，并计算：

```scala
source.filter(col("module_id").isNotNull)
  .groupBy(col("module_id").cast("string"))
  .agg(count(lit(1)).as("doc_count"))
```

选择 `GreedyPlanner` 或 `SqlPlanner`，调用 `RuleStateService`，且仅当状态为 `Applied` 时覆盖写入。按层级和目标索引记录数量，不记录密钥。

- [ ] **步骤 5：添加规则表 DDL**

提供兼容 Hive 的 `CREATE TABLE IF NOT EXISTS` 语句，包含严格规定的十个字段和注释。不要添加版本表或历史表。

- [ ] **步骤 6：运行集成测试并提交**

运行：`mvn -q -DwildcardSuites='com.example.sparkes.planner.RuleRepositorySpec,com.example.sparkes.planner.ModuleIndexPlannerSpec' test`

预期：仓库和入口测试全部通过。

```bash
git add src/main/scala/com/example/sparkes/planner/RuleRepository.scala src/main/scala/com/example/sparkes/planner/ModuleIndexPlanner.scala sql/module_index_rule.sql src/test/scala/com/example/sparkes/planner
git commit -m "feat: add Spark rule planning job"
```

---

### 任务 6：Spark2Es 路由、错误分流与动态 ES 写入

**文件：**

- 新建：`src/main/scala/com/example/sparkes/writer/BackfillRange.scala`
- 新建：`src/main/scala/com/example/sparkes/writer/RouteResolver.scala`
- 新建：`src/main/scala/com/example/sparkes/writer/Spark2Es.scala`
- 测试：`src/test/scala/com/example/sparkes/writer/BackfillRangeSpec.scala`
- 测试：`src/test/scala/com/example/sparkes/writer/RouteResolverSpec.scala`
- 测试：`src/test/scala/com/example/sparkes/writer/Spark2EsSpec.scala`

**接口：**

- 产出：`BackfillRange.forBatch(batchId): BackfillRange(start,end)`。
- 产出：`RouteResolver.resolve(source, rules, batchLabel): RoutedData(businessRows,errorRows)`。
- 产出：`Spark2Es.run(spark, config): WriteSummary`；ES 副作用封装在 `EsSink` 后面，因此测试可使用记录型 sink。

- [ ] **步骤 1：编写失败的 Hash 范围测试**

```scala
assert(BackfillRange.forBatch(0) == BackfillRange("0000", "01ff"))
assert(BackfillRange.forBatch(1) == BackfillRange("0200", "03ff"))
assert(BackfillRange.forBatch(127) == BackfillRange("fe00", "ffff"))
intercept[IllegalArgumentException](BackfillRange.forBatch(128))
```

- [ ] **步骤 2：编写失败的路由测试**

使用本地 DataFrame 覆盖：

- Mid/Tail 和普通 Head 使用 `target_index`。
- 超大 Head 使用 `pmod(xxhash64(doc_id), bucket_count)` 和补零后的三位后缀。
- 缺失、禁用或无效规则生成错误数据行。
- 空白 `doc_id` 生成错误数据行。
- 有效业务数据行在连接器调用前一直保留 `es_target_index`。

- [ ] **步骤 3：运行写入器测试套件并确认 RED**

运行：`mvn -q -DwildcardSuites='com.example.sparkes.writer.*Spec' test`

预期：由于写入器类尚不存在，编译失败。

- [ ] **步骤 4：实现回填过滤和路由**

在 broadcast join 之前应用批次条件：

```scala
substring(md5(col("doc_id").cast("string")), 1, 4)
  .between(lit(range.start), lit(range.end))
```

广播已启用规则，保留源数据原始字段并计算物理目标；只对错误数据行添加 `error_reason`、`job_batch_id` 和 `error_at`。

- [ ] **步骤 5：实现阈值判断与 ES sink**

写入前统计总数和错误数。满足以下条件时，在调用任何 sink 前失败：

```scala
errorCount > config.errorCountThreshold ||
(totalCount > 0 && errorCount.toDouble / totalCount > config.errorRatioThreshold)
```

Dry Run 不执行写入，只返回按索引/错误汇总的结果。非 Dry Run 时，将错误数据行写入固定错误索引，并通过以下方式写入业务数据：

```scala
businessRows
  .repartition(config.writePartitions, col("es_target_index"))
  .saveToEs("{es_target_index}", config.esOptions ++ Map(
    "es.mapping.id" -> "doc_id",
    "es.write.operation" -> "index",
    "es.mapping.exclude" -> "es_target_index"
  ))
```

拒绝任何试图覆盖上述三个固定安全设置的用户 ES 选项。

- [ ] **步骤 6：运行写入器测试并提交**

运行：`mvn -q -DwildcardSuites='com.example.sparkes.writer.*Spec' test`

预期：Hash、路由、阈值、Dry Run 和记录型 sink 的所有断言通过。

```bash
git add src/main/scala/com/example/sparkes/writer src/test/scala/com/example/sparkes/writer
git commit -m "feat: add validated dynamic Elasticsearch writer"
```

---

### 任务 7：Spark Submit 包装脚本与顺序回填重试

**文件：**

- 新建：`bin/module_index_planner.sh`
- 新建：`bin/spark2es_daily.sh`
- 新建：`bin/es_full_backfill.sh`
- 新建：`src/test/bash/es_full_backfill_test.sh`

**接口：**

- 使用：任务 5 和任务 6 的主类名称与参数。
- 产出：遵循 CLI > 环境变量 > 默认值优先级的可执行脚本。

- [ ] **步骤 1：编写假 spark-submit 测试工具**

测试必须创建一个临时假可执行文件，将接收的参数追加到日志，并对 `FAIL_BATCHES` 中列出的 ID 以非零状态退出。断言：

```text
no --batch-id       => first pass contains exactly 0..127
--batch-id 35       => exactly one first-pass invocation for 35
failure at 2 and 9  => 3 is still attempted and 2/9 are retried after 127
retry still fails   => script exits nonzero and prints final failed IDs
CLI value           => overrides matching environment value
```

- [ ] **步骤 2：运行 Shell 测试并确认 RED**

运行：`bash src/test/bash/es_full_backfill_test.sh`

预期：由于 `bin/es_full_backfill.sh` 尚不存在而失败。

- [ ] **步骤 3：实现包装脚本通用行为**

使用 Bash 数组保存 `spark-submit` 参数，对所有变量展开加引号，拒绝未知参数，校验数值，安全创建日志目录，绝不使用 `eval`。`--help` 输出必须展示默认值。

- [ ] **步骤 4：实现顺序回填和一次重试**

使用一个首轮循环和一个重试循环。将失败 ID 保存在数组中，为每次尝试保留独立的 `batch-<id>-attempt-<n>.log`，通过 `tee` 实时输出，并用 `PIPESTATUS[0]` 保留 Spark 退出状态。只有所有请求批次在最多一次重试后成功时才返回零。

- [ ] **步骤 5：运行语法检查/测试并提交**

运行：

```bash
bash -n bin/module_index_planner.sh
bash -n bin/spark2es_daily.sh
bash -n bin/es_full_backfill.sh
bash src/test/bash/es_full_backfill_test.sh
```

预期：语法检查和所有假 submit 场景均通过。

```bash
git add bin src/test/bash
git commit -m "feat: add planner daily and backfill runners"
```

---

### 任务 8：Elasticsearch 示例与运维文档

**文件：**

- 新建：`sql/elasticsearch/index_templates.json`
- 新建：`sql/elasticsearch/alias_examples.json`
- 新建：`README.md`
- 测试：`src/test/bash/assets_test.sh`

**接口：**

- 使用：任务 1–7 确立的所有公开 CLI 和默认值。
- 产出：可复制的 ES 7.17 请求和端到端运维说明。

- [ ] **步骤 1：编写失败的资源检查**

测试必须使用可用的 JSON 解析器解析每个 JSON 请求体，断言 Mid 有 5 个 primary shard、Tail 有 2 个，两者均有 1 个 replica，并检查 README 是否包含 `init`、`daily`、`greedy`、`sql`、Dry Run、单批回填、全部 128 批和 Maven 测试命令。

- [ ] **步骤 2：运行资源检查并确认 RED**

运行：`bash src/test/bash/assets_test.sh`

预期：由于 JSON 和 README 文件尚不存在而失败。

- [ ] **步骤 3：添加 ES 7.17 请求示例**

为 `doc_meta_mid_*` 和 `doc_meta_tail_*` 添加 composable template，两者均设置 `refresh_interval=30s`，业务 mapping 占位字段只包含 `module_id`/`doc_id` keyword 示例。添加以下 alias 操作：带过滤条件的共享索引、独立 Head 索引，以及覆盖多个索引的超大 Head alias。为每个端点和请求体添加标记，使文件可粘贴到 Kibana Dev Tools 中，并且不会自动执行。

- [ ] **步骤 4：编写 README 运维指南**

记录架构、规则 schema、配置优先级、构建产物、精确主类、B/C 规划器取舍、init/daily 命令、外部 SQL URI、Dry Run、日常写入、源数据 Hash 分区警告、全量/单批回填、失败日志、错误阈值、alias 流程、模块迁移步骤、shard 规格、凭据注入、测试和回滚限制。

- [ ] **步骤 5：运行资源测试并提交**

运行：`bash src/test/bash/assets_test.sh`

预期：所有 JSON、默认值和 README 断言通过。

```bash
git add sql/elasticsearch README.md src/test/bash/assets_test.sh
git commit -m "docs: add Elasticsearch assets and operations guide"
```

---

### 任务 9：完整验证与可发布 Git 状态

**文件：**

- 只修改验证失败直接涉及的文件。

**接口：**

- 使用：此前所有任务的产出。
- 产出：干净、经过测试，且不存在未跟踪构建产物或密钥文件的仓库。

- [ ] **步骤 1：运行所有可用的自动验证**

运行：

```bash
mvn clean test
bash src/test/bash/es_full_backfill_test.sh
bash src/test/bash/assets_test.sh
bash -n bin/module_index_planner.sh bin/spark2es_daily.sh bin/es_full_backfill.sh
```

预期：所有可用命令均以 0 退出。如果 Maven 不可用，记录缺失的具体可执行文件，并继续运行全部 Bash/静态检查。

- [ ] **步骤 2：检查构建和依赖元数据**

运行：

```bash
mvn -q help:evaluate -Dexpression=project.version -DforceStdout
mvn -q dependency:tree
jar tf target/spark-es-toolkit-*-shaded.jar
```

预期：shaded JAR 包含项目类/资源，不包含 Spark 和 ES-Hadoop 实现类，并包含 C 规划器 SQL 资源。

- [ ] **步骤 3：运行仓库卫生检查**

运行：

```bash
git diff --check
git status --short
git log --oneline --decorate -10
rg -n -i '(password|secret|token)\s*[=:]\s*[^$<{[:space:]]+' --glob '!docs/superpowers/**' .
```

预期：无空白字符错误、无凭据、无异常未跟踪文件，提交记录清晰且每个提交范围集中。

- [ ] **步骤 4：仅在需要时提交验证修复**

如果验证要求修改源码，重新运行失败命令及完整相关测试套件，然后只提交这些修复：

只暂存 `git status --short` 报告的具体路径，范围限于 `pom.xml`、`bin/`、`conf/`、`sql/`、`src/main/`、`src/test/` 和 `README.md`，随后提交：

```bash
git commit -m "fix: resolve final verification findings"
```

如果没有文件变化，不要创建空提交。

- [ ] **步骤 5：准备完成报告**

报告项目路径、主要入口、准确的测试命令/结果、构建后的 Maven 产物路径、Git 提交范围，以及本地环境中无法执行的验证。除非实际使用过相关系统，否则不要宣称已完成 Spark 集群或 Elasticsearch 集群验证。
