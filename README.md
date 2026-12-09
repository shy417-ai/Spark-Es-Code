# Spark–Elasticsearch 工具集

该 Maven/Scala 工具集用于规划稳定的模块到索引路由规则，并将 Spark 数据行直接写入 Elasticsearch 7.17 的物理索引。项目包含两个相互独立的 Spark 入口：

- `com.example.sparkes.planner.ModuleIndexPlanner`：创建或更新 `module_index_rule`。
- `com.example.sparkes.writer.Spark2Es`：读取规则快照并写入源数据。

规划器不会创建 Elasticsearch 索引，写入器也不会修改路由规则。模板、索引、别名和数据迁移需要在集群侧按运维流程单独执行。

## 构建与目录

构建 shaded 作业包（Spark 和 Elasticsearch 连接器依赖由运行环境提供）：

```bash
mvn package
```

启动脚本默认使用 `target/spark-es-toolkit-1.0.0-SNAPSHOT-shaded.jar`。首次部署时使用 `sql/module_index_rule.sql` 创建规则表。Elasticsearch 7.17 请求示例位于 `sql/elasticsearch/index_templates.json` 和 `sql/elasticsearch/alias_examples.json`；每个示例均包含标注过的 Kibana Dev Tools 请求端点和可独立解析的 JSON 请求体。

`conf/application-example.conf` 汇总了不含密钥的 Spark 与连接器配置。各启动脚本通过文档中列出的命令行选项和环境变量接收配置。

## 规则状态与路由

`default.module_index_rule` 为每个 `module_id` 保存一条当前规则：

| 字段 | 含义 |
|---|---|
| `module_id` | 唯一模块标识 |
| `tier` | `HEAD`、`MID` 或 `TAIL` |
| `target_index` | 普通规则对应的固定物理索引 |
| `index_prefix`、`bucket_count` | 超大 Head 规则使用的固定哈希索引族；普通规则使用 `bucket_count=1` |
| `doc_count`、`last_batch_id` | 累计文档数和幂等批次标记 |
| `enabled` | 写入许可开关 |
| `created_at`、`updated_at` | 规则生命周期时间戳 |

默认情况下，文档数少于 20,000,000 的模块归为 Tail；20,000,000 到 100,000,000（含）归为 Mid；更大的模块归为 Head。只有文档数超过 500,000,000 的 Head 才会分桶，桶数为 `ceil(doc_count / 500,000,000)`，且至少为 2。默认 `index-root=doc_meta` 时，Mid 使用 `doc_meta_mid_000` 到 `_007`，Tail 使用 `_000` 到 `_003`，普通 Head 使用 `doc_meta_head_<module_id>`，分桶 Head 使用 `doc_meta_head_<module_id>_<三位桶编号>`。

写入器会广播规则快照，把无效或无法匹配的数据行发送到错误流，并以 `_id=doc_id` 和 Elasticsearch `index` 操作语义将业务数据直接写入物理索引。写入器不会通过 alias 写入；动态辅助字段 `es_target_index` 会从 `_source` 中排除。

## 配置与安全

具有命令行选项的应用配置按 **命令行选项 > 大写环境变量（连字符转为下划线）> 代码默认值** 的优先级解析。例如，`--source-table` 覆盖 `SOURCE_TABLE`，后者覆盖 `default.source_table`。该规则适用于规划器和写入器选项，包括受支持的 `--es-*` 连接器参数；它不适用于没有对应命令行参数的 runner 控制项。

规划器的完整默认值为：`--mode=init`、`--planner-type=greedy`、`--source-table=default.source_table`、`--rule-table=default.module_index_rule`、`--allow-reinitialize=false`、`--tail-upper-exclusive=20000000`、`--mid-upper-inclusive=100000000`、`--huge-head-threshold-exclusive=500000000`、`--docs-per-head-bucket=500000000`、`--mid-index-count=8`、`--tail-index-count=4` 和 `--index-root=doc_meta`。写入器默认值为：`--source-table=default.source_table`、`--rule-table=default.module_index_rule`、`--dry-run=false`、`--write-partitions=1`、`--error-index=module_index_error`、`--error-count-threshold=0` 和 `--error-ratio-threshold=0.0`。

规划器的 runner 控制项仅支持环境变量，包括 `SPARK_SUBMIT=spark-submit` 和 `APP_JAR=target/spark-es-toolkit-1.0.0-SNAPSHOT-shaded.jar`。这些不是命令行参数。写入和回填兼容旧脚本的 `SPARK_SUBMIT_BIN`、`--app-jar`、`--master`、`--deploy-mode`、`--executor-cores`、`--executor-memory`、`--connector-jar` 和可重复的 `--conf`，也支持下划线形式。ES Connector 由集群提供时可直接提交应用 JAR；使用独立 Connector JAR 时可用 `--connector-jar` 生成 Spark 的 `--jars` 参数。构建默认保留 Devproj 的 Spark 3.3.2、Scala 2.12.15 和 ES Connector 7.17.17。

写入器仅接受以下连接器参数：`--es-nodes`、`--es-port`、`--es-net-ssl`、`--es-nodes-wan-only`、`--es-batch-size-entries`、`--es-batch-size-bytes` 和 `--es-http-timeout`。不要尝试覆盖 `es.mapping.id`、`es.write.operation` 或 `es.mapping.exclude`；作业会固定这些配置以保证动态路由安全。

仓库、命令历史和示例配置中都不应包含凭据。脚本有意不提供认证用户名/密码参数，因此 `ES_NET_HTTP_AUTH_PASS` 之类的环境变量不会被自动转发。请让调度器或平台托管的密钥集成在 Spark 提交或运行阶段注入 Elasticsearch Hadoop 连接器的认证配置（例如通过安全的 Hadoop/Spark 配置），并确保其不会写入日志。当 CLI 报告格式错误的选项时，会对名称中包含 `password`、`secret` 或 `token` 的参数进行脱敏。

## 规则规划

规划代码按 A、B、C 放在 `com.example.sparkes.planner.a`、`b`、`c`，随同一份应用 JAR 打包。

| 方案 | 入口 | 规则数据 |
| --- | --- | --- |
| A | `bin/module_index_planner_a.sh` | 保存草稿和历史发布，Spark 读取最新发布视图 |
| B | `bin/module_index_planner.sh --planner-type b` | Scala 贪心分配，使用现行 `module_index_rule` |
| C | `bin/module_index_planner.sh --planner-type c` | Spark SQL 分配，使用现行 `module_index_rule` |

`--planner-type greedy` 和 `--planner-type sql` 分别是 B 和 C 的兼容参数。云端单表 B 的两个历史类名仍可直接提交。

### A 版规则发布

A 使用全量模块统计生成 `DRAFT`。已有模块沿用层级、索引和桶数，重新统计能在本次源表中找到的模块文档总量。新增 MID/TAIL 分配到当前累计负载最低的共享索引，TAIL 按模块 ID 稳定排序。发布后草稿成为 `PUBLISHED`，上一发布版本显示为 `RETIRED`。

```bash
spark-sql --database warehouse -f sql/planner/a/module_index_rule.sql
bin/module_index_planner_a.sh --action draft --database warehouse \
  --version v001 --source-table warehouse.full_metadata
bin/module_index_planner_a.sh --action status --database warehouse
bin/module_index_planner_a.sh --action publish --database warehouse --version v001
bin/spark2es_daily.sh --dry-run true --source-table warehouse.daily_metadata \
  --rule-table warehouse.module_index_rule_a_current
```

本仓库的 A 版使用 `module_index_rule_a_snapshot` 保存不可变草稿，发布时注册 Hive 分区指向已有快照。相同发布序号只能注册一次。草稿基于过期版本时，须重新生成草稿。发布分区引用快照文件，归档时需保留被引用的快照。首次在已有 ES 数据的环境使用 A 时，应在隔离数据库生成规则并核对既有路由，再将写入器切到发布视图。

### B 和 C 版规则规划

首次生成规则快照时，使用生产环境默认的 B 规划器：

```bash
bin/module_index_planner.sh --mode init --planner-type greedy \
  --source-table warehouse.source_table \
  --rule-table warehouse.module_index_rule
```

`init` 会计算完整替换结果；如果规则表非空，则拒绝执行，除非显式指定 `--allow-reinitialize true`。该开关代表运维人员明确授权覆盖，因此执行前应创建并验证可信的 metastore/存储快照。它既不会迁移 Elasticsearch 数据，也不会切换 alias，不能当作数据迁移或回滚机制。

日增量处理需要使用唯一的业务批次标识，并提供增量数据源或过滤条件：

```bash
bin/module_index_planner.sh --mode daily --batch-id 2026-09-04 \
  --source-table warehouse.source_table \
  --rule-table warehouse.module_index_rule \
  --where "dt = '2026-09-04'"
```

Daily 会保留每个已有模块的层级和物理路由，只把本批次观测到的增量加入 `doc_count`，并为新模块分配规则。已经完整应用的重复批次会被跳过；部分模块已标记、部分未标记的批次会失败，必须先从可信规则表快照恢复再重试。不要并发运行规划器和写入器：规则表经过生成、校验后使用 Spark overwrite 语义替换，这不是跨系统事务。如果规划失败，不要启动 Elasticsearch 写入。

规则表含 `bucket_no` 时按旧版表结构读写。已有索引名、桶数和开关沿用历史值，新的 MID/TAIL 规则继续使用两位尾号。旧 Plan C Daily 表如果缺少 `last_batch_id`，先确定可靠的增量处理进度，再为表增加 STRING 类型的批次字段。字段保存每个模块最后一次累计的批次，跨后续日期补跑更早的规则累计应先核对快照。写入器可以直接读旧 Plan C 的路由字段。

`greedy`（B）按新 MID/TAIL 模块的文档数降序排列，逐个放入当前负载最低的共享索引。它会计算已有规则的负载。云端最后的单表 Plan B 位于 `com.example.sparkes.planner.b.ModuleIndexPlannerB`，`com.example.esplanner.ModuleIndexPlannerB` 和 `com.example.es.ModuleIndexPlannerB` 都指向这份实现。该入口支持 `--mode init|daily`、`--source-table`、`--rule-table`、`--batch-id`、`--mid-buckets` 和 `--tail-buckets`。INIT 可创建旧版规则表，DAILY 按模块检查本批次是否已累计，保留原路由和启用状态。

`sql`（C）的默认查询采用云端最后全量 SQL 的 LPT 贪心算法。共享模块按文档数降序分配到当前累计负载最小的桶，负载相同时按桶号选取。它从零统计本次输入的共享模块负载。

C 规划器可以使用内置 SQL，也可以指向返回规定规划 schema 的本地或 Hadoop 文件系统 URI。外部 SQL 只负责分配查询，不具备写规则表的权限：

```bash
bin/module_index_planner.sh --mode init --planner-type sql \
  --planner-sql hdfs:///team/sql/module-index-planner-c.sql \
  --source-table warehouse.source_table \
  --rule-table warehouse.module_index_rule
```

需要复现聊天中 Daily SQL 的蛇形分配时，把 `sql/module_index_shared_snake.sql` 放到 Spark driver 可访问的位置，再通过 `--planner-type sql --planner-sql <URI>` 使用。该文件只计算新增共享模块的目标索引，规则累计和写回由同一个规划器处理。

`sql/module_index_planner_C.sql` 和 `sql/module_index_planner_C_daily.sql` 分别保留云端全量和 Daily SQL。全量脚本会重算并覆盖当前数据库的 `module_index_rule`。Daily 脚本按蛇形分配新增模块，同一增量重复执行会重复累计。独立验证这两个脚本时使用隔离数据库和旧版规则表结构。

## 日常写入与错误策略

首先执行不产生写入的路由检查。Dry Run 仍会读取源表和规则表并统计路由与错误，但不会连接 Elasticsearch：

```bash
bin/spark2es_daily.sh --dry-run true \
  --source-table warehouse.source_table \
  --rule-table warehouse.module_index_rule
```

关联的规划任务成功后，再执行日常写入：

```bash
bin/spark2es_daily.sh --dry-run false \
  --source-table warehouse.source_table \
  --rule-table warehouse.module_index_rule \
  --where "dt = '2026-09-04'" \
  --es-nodes es-a.example.net,es-b.example.net \
  --es-port 9200 --es-net-ssl true --es-nodes-wan-only true
```

空白 `doc_id`/`module_id`，以及缺失、禁用、重复或结构无效的规则都会进入错误流。在发送业务或错误文档之前会先检查阈值。因此默认的零阈值会使任何错误直接导致任务失败，且不会持久化错误流。若允许有限错误并写入 `module_index_error`，需要显式设置两个限制，例如 `--error-count-threshold 10000 --error-ratio-threshold 0.001`，随后应在重放前调查错误索引。低阈值是一种控制手段，不是回滚机制：任务后期失败前已经完成的 Elasticsearch 写入，可能仍需要显式清理或 reindex 方案。

## 全量回填

回填任务根据 `md5(doc_id)` 前缀范围进行确定性分片。`--batch-id` 接受 `0..127`；批次 0 对应 `0000..01ff`，批次 127 对应 `fe00..ffff`。运行单个批次：

```bash
bin/es_full_backfill.sh --batch-id 0 \
  --source-table warehouse.source_table \
  --rule-table warehouse.module_index_rule \
  --write-partitions 16
```

依次运行全部 128 个批次（首轮失败的批次会在首轮全部结束后重试一次）：

```bash
bin/es_full_backfill.sh \
  --source-table warehouse.source_table \
  --rule-table warehouse.module_index_rule
```

默认使用 `LOG_DIR=logs/es_backfill`。可通过 `--log-root` 和 `--run-id` 为一次执行选择独立日志目录。目录包含 `summary.log`、`failed_initial.txt`、`failed_final.txt` 及每次尝试的 `batch-<id>-attempt-<n>.log`。最终仍失败时，脚本以非零状态退出。处理原因后，可使用 `--batch-id` 补跑对应批次。空 `doc_id` 和只有空格的 `doc_id` 统一进入第 0 批的错误流，是否写错误索引仍受错误阈值控制。如果源表无法按哈希条件裁剪，每个批次可能扫描源表。

## Elasticsearch 模板、alias 与迁移

创建匹配的物理索引前，先应用 `sql/elasticsearch/index_templates.json` 中的 Mid 和 Tail composable template。示例使用 `refresh_interval=30s`，Mid 配置 5 个 primary shard 和 1 个 replica，Tail 配置 2 个 primary shard 和 1 个 replica；mapping 仅包含 `module_id` 和 `doc_id` 两个 keyword 占位字段。投产前应替换为完整且一致的业务 mapping。建议以每个 primary shard 约 20 GB 为目标，并在达到 25 GB 前准备扩容；实际 shard 数还取决于数据保留周期、压缩率、查询负载、节点容量和恢复目标。

Alias 仅用于查询。`sql/elasticsearch/alias_examples.json` 展示了共享 Mid/Tail 索引的过滤 alias、独立 Head 索引的 alias，以及跨多个分桶 Head 索引的 alias。共享 alias 必须保留精确的 `module_id` 过滤条件，且不能作为 Spark 写入目标。

`sql/elasticsearch/es-7.17-production-index-templates.http` 保存聊天中的另一套模板参数，HEAD/MID/TAIL 分别为 6/6/2 个主分片，每主分片 2 个副本。它与本仓库早期示例的 MID 5 个主分片和 1 个副本有差异。建索引前按内网生效的 settings 选定模板。

可以通过 Beeline 生成 Alias 请求，默认打印 JSON。核对后传入 `--es-url` 和 `--apply`，由 curl 提交 `_aliases` 请求。命令只增加规则表中的映射，适用于新索引的 Alias 初始化。

```bash
bin/sync_module_aliases.sh --beeline-url 'jdbc:hive2://spark-host:10000' \
  --rule-table warehouse.module_index_rule
```

迁移模块时，应先停止或隔离其写入器并保存规则表快照；创建并验证目标索引/template；reindex 或双写校验模块文档；通过受控 reinitialize 或可信表恢复流程更新模块规则；随后原子调整读取 alias 并恢复写入。删除任何内容前都必须核对数量和样本。本工具集有意不自动完成这些动作：已有 Daily 规则会保留原物理路由，不提供自动迁移、alias 切换、索引创建/删除或 Elasticsearch 回滚。只有在运维批准的数据恢复方案下才能恢复 alias 和可信规则表快照；仅覆盖规则表无法撤销已写入 Elasticsearch 的文档。

## 验证

在 Maven/Spark 依赖可用的环境中运行 Maven 测试，然后执行可移植的 Shell/静态检查：

```bash
mvn test
bash src/test/bash/es_full_backfill_test.sh
bash src/test/bash/assets_test.sh
bash -n bin/module_index_planner.sh bin/spark2es_daily.sh bin/es_full_backfill.sh
```

Template 和 alias 示例只是静态请求。测试会解析每个标记的请求体，但不会连接 Elasticsearch 集群。
