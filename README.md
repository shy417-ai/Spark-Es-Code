# Spark–Elasticsearch 工具集

索引规划和 Spark 写入分开维护。用 IntelliJ IDEA 打开根目录的 `pom.xml`，Maven 项目树会列出以下模块。

| IDEA 模块 | 源码与入口 |
| --- | --- |
| `planner-a` | `src/main/scala` 中的版本规划器，使用 `bin/module_index_planner_a.sh` |
| `planner-b` | [ModuleIndexPlannerB.scala](planner-b/src/main/scala/com/example/esplanner/ModuleIndexPlannerB.scala)，使用 `bin/module_index_planner.sh` |
| `planner-c` | `sql/` 下的全量和 Daily Spark SQL，使用 `bin/module_index_planner_c.sh` |
| `spark-es-writer` | [Spark2Es.scala](spark-es-writer/src/main/scala/com/example/es/Spark2Es.scala)，使用 `bin/spark2es_daily.sh` 和 `bin/es_full_backfill.sh` |
| `planner-common` | A 使用的规则模型及工具类 |

根工程负责汇总 Maven 模块。A、B、C 可独立查阅，规划器之间没有依赖。C 直接通过 `spark-sql` 执行。

## 作业包与 Elasticsearch 配置

A、B、写入器各有自己的作业包，路径分别为 `planner-a/target/planner-a-1.0.0-SNAPSHOT-shaded.jar`、`planner-b/target/planner-b-1.0.0-SNAPSHOT-shaded.jar` 和 `spark-es-writer/target/spark-es-writer-1.0.0-SNAPSHOT-shaded.jar`。提交脚本可通过 `APP_JAR` 指定部署位置。Elasticsearch 的模板和 Alias 示例在 `sql/elasticsearch/`。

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
| `updated_at` | 规则更新时间 |
| `bucket_no` | 单文件 B 版的 MID/TAIL 共享索引编号 |

默认情况下，文档数少于 20,000,000 的模块归为 Tail；20,000,000 到 100,000,000（含）归为 Mid；更大的模块归为 Head。只有文档数超过 500,000,000 的 Head 才会分桶，桶数为 `ceil(doc_count / 500,000,000)`，且至少为 2。B 默认使用 `doc_meta_mid_00` 到 `_07`、`doc_meta_tail_00` 到 `_03`；普通 Head 使用 `doc_meta_head_<module_id>`，分桶 Head 使用 `doc_meta_head_<module_id>_<三位桶编号>`。

写入器使用云端单文件版 `com.example.es.Spark2Es`。它广播启用规则，按物理索引写入 Elasticsearch，采用 `_id=doc_id` 和 `index` 操作。动态辅助字段 `es_target_index` 会从 `_source` 中排除。

## 配置与安全

具有命令行选项的应用配置按 **命令行选项 > 大写环境变量（连字符转为下划线）> 代码默认值** 的优先级解析。例如，`--source-table` 覆盖 `SOURCE_TABLE`。

Scala 入口需要 `--source-table` 和 `--es-nodes`。默认规则表为 `module_index_rule`，分区数为 12，每批最多 1000 条。错误索引为 `doc_meta_write_error`，默认阈值为 10000 条或 0.001。直接提交类时 Dry Run 默认开启，两个 Shell 入口默认传入 `--dry-run false`。

A 和 B 的提交脚本通过 `SPARK_SUBMIT=spark-submit` 和 `APP_JAR` 选择启动器和作业包。写入和回填兼容旧脚本的 `SPARK_SUBMIT_BIN`、`--app-jar`、`--master`、`--deploy-mode`、`--executor-cores`、`--executor-memory`、`--connector-jar` 和可重复的 `--conf`，也支持下划线形式。ES Connector 由集群提供时可直接提交应用 JAR；使用独立 Connector JAR 时可用 `--connector-jar` 生成 Spark 的 `--jars` 参数。构建默认保留 Devproj 的 Spark 3.3.2、Scala 2.12.15 和 ES Connector 7.17.17。

写入器固定开启 WAN 模式。使用 `--conf spark.es.<key>=<value>` 提交额外 Connector 参数。Shell 也支持 `--es-net-ssl`、`--es-batch-size-bytes` 和 `--es-http-timeout`，并转换为对应的 Spark 配置。

仓库、命令历史和示例配置中都不应包含凭据。脚本有意不提供认证用户名/密码参数，因此 `ES_NET_HTTP_AUTH_PASS` 之类的环境变量不会被自动转发。请让调度器或平台托管的密钥集成在 Spark 提交或运行阶段注入 Elasticsearch Hadoop 连接器的认证配置（例如通过安全的 Hadoop/Spark 配置），并确保其不会写入日志。回填脚本的摘要记录提交命令和主类名称，Spark 参数值不写入该行。

## 规则规划

### A 版规则发布

A 使用全量模块统计生成 `DRAFT`。已有模块沿用层级、索引和桶数，重新统计能在本次源表中找到的模块文档总量。新增 MID/TAIL 分配到当前累计负载最低的共享索引，TAIL 按模块 ID 稳定排序。发布后草稿成为 `PUBLISHED`，上一发布版本显示为 `RETIRED`。

```bash
spark-sql --database warehouse -f planner-a/sql/module_index_rule.sql
bin/module_index_planner_a.sh --action draft --database warehouse \
  --version v001 --source-table warehouse.full_metadata
bin/module_index_planner_a.sh --action status --database warehouse
bin/module_index_planner_a.sh --action publish --database warehouse --version v001
bin/spark2es_daily.sh --dry-run true --source-table warehouse.daily_metadata \
  --rule-table warehouse.module_index_rule_a_current
```

本仓库的 A 版使用 `module_index_rule_a_snapshot` 保存不可变草稿，发布时注册 Hive 分区指向已有快照。相同发布序号只能注册一次。草稿基于过期版本时，须重新生成草稿。发布分区引用快照文件，归档时需保留被引用的快照。首次在已有 ES 数据的环境使用 A 时，应在隔离数据库生成规则并核对既有路由，再将写入器切到发布视图。

### B 版单文件规划

B 使用 `com.example.esplanner.ModuleIndexPlannerB`，包含规则建表、模块统计、分桶和写回逻辑。初始化读取全量表，在规则表缺失时创建表，要求现有启用规则为空。日增量读取增量表，保留启用模块的索引映射，按 `last_batch_id` 逐模块跳过已计入本批的增量。

```bash
bin/module_index_planner.sh --mode init --batch-id init-20260903 \
  --source-table warehouse.full_metadata --rule-table warehouse.module_index_rule
bin/module_index_planner.sh --mode daily --batch-id 20260903 \
  --source-table warehouse.daily_metadata --rule-table warehouse.module_index_rule
```

`--mid-buckets` 和 `--tail-buckets` 默认分别为 8 和 4。B 按列顺序覆盖规则表；已有表应与单文件中的建表定义一致，包含 `bucket_no` 和 `last_batch_id`。原版读取启用的旧规则，覆盖时只保留启用规则与新生成的规则。

### C 版独立 SQL

C 通过 Spark SQL 直接执行。启动脚本默认使用独立的 `spark_es_c` 数据库，先在 metastore 中创建该数据库。需要指定另一处隔离数据库时，使用 `PLANNER_C_DATABASE`。

| SQL | 行为 |
| --- | --- |
| `planner-c/sql/module_index_planner_C.sql` | 全量重算，共享模块按累计负载贪心分配，覆盖 C 的规则表 |
| `planner-c/sql/module_index_planner_C_daily.sql` | 保留旧模块路由，增量累计，新模块按蛇形分配 |

```bash
bin/module_index_planner_c.sh full warehouse.full_metadata
bin/module_index_planner_c.sh daily warehouse.daily_metadata
```

Daily SQL 以当天新增数据为输入，重复执行会重复累计。Spark 写入读取 C 时，传入 `--rule-table spark_es_c.module_index_rule`。

## 日常写入与错误策略

首先执行不产生写入的路由检查。Dry Run 仍会读取源表和规则表并统计路由与错误，但不会连接 Elasticsearch：

```bash
bin/spark2es_daily.sh --dry-run true \
  --source-table warehouse.source_table \
  --rule-table warehouse.module_index_rule \
  --es-nodes es-a.example.net,es-b.example.net
```

关联的规划任务成功后，再执行日常写入：

```bash
bin/spark2es_daily.sh --dry-run false \
  --source-table warehouse.source_table \
  --rule-table warehouse.module_index_rule \
  --where "dt = '2026-09-04'" \
  --es-nodes es-a.example.net,es-b.example.net \
  --es-port 9200 --es-net-ssl true
```

缺失规则、无效分桶或空目标索引会产生错误记录，启用规则重复时任务会失败。写入前检查 `--max-error-count` 和 `--max-error-rate`。任一阈值超出时，本次写入停止。

## 全量回填

回填任务根据 `md5(doc_id)` 前缀范围进行确定性分片。`--batch-id` 接受 `0..127`；批次 0 对应 `0000..01ff`，批次 127 对应 `fe00..ffff`。运行单个批次：

```bash
bin/es_full_backfill.sh --batch-id 0 \
  --source-table warehouse.source_table \
  --rule-table warehouse.module_index_rule \
  --es-nodes es-a.example.net,es-b.example.net \
  --partitions 16
```

依次运行全部 128 个批次（首轮失败的批次会在首轮全部结束后重试一次）：

```bash
bin/es_full_backfill.sh \
  --source-table warehouse.source_table \
  --rule-table warehouse.module_index_rule \
  --es-nodes es-a.example.net,es-b.example.net
```

回填默认按云端脚本的方式使用 YARN cluster。在 `LOG_ROOT` 下为每次运行建目录，保存 `summary.log`、`all_batches.log`、失败批次清单以及 `batch_<id>_initial.log` 和补跑日志。可用 `--run-id` 指定目录名。原版 MD5 区间过滤会跳过 `NULL doc_id`。如果源表无法按哈希条件裁剪，每个批次可能扫描源表。

## Elasticsearch 模板、alias 与迁移

创建匹配的物理索引前，先应用 `sql/elasticsearch/index_templates.json` 中的 Mid 和 Tail composable template。示例使用 `refresh_interval=30s`，Mid 配置 5 个 primary shard 和 1 个 replica，Tail 配置 2 个 primary shard 和 1 个 replica；mapping 仅包含 `module_id` 和 `doc_id` 两个 keyword 占位字段。投产前应替换为完整且一致的业务 mapping。建议以每个 primary shard 约 20 GB 为目标，并在达到 25 GB 前准备扩容；实际 shard 数还取决于数据保留周期、压缩率、查询负载、节点容量和恢复目标。

Alias 仅用于查询。`sql/elasticsearch/alias_examples.json` 展示了共享 Mid/Tail 索引的过滤 alias、独立 Head 索引的 alias，以及跨多个分桶 Head 索引的 alias。共享 alias 必须保留精确的 `module_id` 过滤条件，且不能作为 Spark 写入目标。

`sql/elasticsearch/es-7.17-production-index-templates.http` 保存聊天中的另一套模板参数，HEAD/MID/TAIL 分别为 6/6/2 个主分片，每主分片 2 个副本。它与本仓库早期示例的 MID 5 个主分片和 1 个副本有差异。建索引前按内网生效的 settings 选定模板。

可以通过 Beeline 生成 Alias 请求，默认打印 JSON。核对后传入 `--es-url` 和 `--apply`，由 curl 提交 `_aliases` 请求。命令只增加规则表中的映射，适用于新索引的 Alias 初始化。

```bash
bin/sync_module_aliases.sh --beeline-url 'jdbc:hive2://spark-host:10000' \
  --rule-table warehouse.module_index_rule
```

迁移模块时，应先停止或隔离其写入器并保存规则表快照；创建并验证目标索引/template；reindex 或双写校验模块文档；通过规则表维护或可信表恢复流程更新模块规则；随后原子调整读取 alias 并恢复写入。删除任何内容前都必须核对数量和样本。本工具集有意不自动完成这些动作：已有 Daily 规则会保留原物理路由，不提供自动迁移、alias 切换、索引创建/删除或 Elasticsearch 回滚。只有在运维批准的数据恢复方案下才能恢复 alias 和可信规则表快照；仅覆盖规则表无法撤销已写入 Elasticsearch 的文档。

## 验证

需要验证时，可以在 Maven/Spark 依赖可用的环境中运行 Scala 测试，并检查提交脚本语法。

```bash
mvn test
for script in bin/*.sh; do
  bash -n "$script"
done
```

Elasticsearch Template 和 Alias 示例位于 `sql/elasticsearch/`。
