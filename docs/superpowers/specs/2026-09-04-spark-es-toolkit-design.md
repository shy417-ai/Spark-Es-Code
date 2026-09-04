# Spark–ES Toolkit 设计说明

## 1. 目标

将现有 Spark–Elasticsearch 讨论中已经确认的索引规划、日批写入和全量铺底方案整合为一个可维护的 Maven 项目。

项目使用 Scala 2.12、Spark 3.x、Elasticsearch 7.17，以及 `elasticsearch-spark-30_2.12:7.17.x`。项目产出一个可提交的 JAR，并提供运行脚本、建表 SQL、Elasticsearch 模板示例、测试和操作文档。

核心目标：

- 以 `module_index_rule` 作为稳定的模块路由状态表。
- 同时保留 B 版 Scala 贪心规划器和 C 版 Spark SQL 规划器。
- 以 B 版作为生产默认实现，以 C 版作为验证和结果对照实现。
- 统一规则表结构、配置、校验和持久化语义，避免两种规划器发生行为漂移。
- 支持每日增量写入和 27 亿历史数据的 128 批顺序铺底。
- 通过 `_id=doc_id` 和 `index` 写入操作支持幂等重跑。

## 2. 范围

项目包含：

- `ModuleIndexPlanner` 规则规划作业。
- B 版 `GreedyPlanner`。
- C 版 `SqlPlanner` 及可替换 SQL 文件。
- `Spark2Es` 动态索引写入作业。
- 规则表建表 SQL。
- Elasticsearch 7.17 Head、Mid、Tail 模板和 alias 示例。
- 日批、规划和全量铺底 Shell。
- 单元测试、脚本测试和 README。
- Git 版本记录。

项目不自动执行以下高风险操作：

- 不自动创建或删除生产 Elasticsearch 索引。
- 不自动迁移已经分配的模块。
- 不自动切换 alias 或删除旧索引。
- 不在本规模块跨越 Head、Mid、Tail 阈值后自动改写其既有路由。

上述操作仅提供示例和操作步骤，由运维人员明确执行。

## 3. 总体架构

项目采用单 Maven 模块、单 JAR、双规划策略：

```text
ModuleIndexPlanner
  ├── greedy：B 版 Scala 贪心规划器，生产默认
  └── sql：C 版 Spark SQL 规划器，验证和对照
               │
               ▼
       module_index_rule
               │
               ▼
           Spark2Es
  ├── daily：每日增量写入
  └── backfill：单个 Hash 批次铺底
               │
               ▼
       Elasticsearch 7.17
  ├── Head 独立或固定 Hash 索引
  ├── Mid 共享索引
  └── Tail 共享索引
```

规划器与写入器是不同的 Spark 主类。规划器只维护规则表，写入器只消费规则表并写入物理索引。

## 4. 项目结构

```text
spark-es-toolkit/
├── pom.xml
├── README.md
├── .gitignore
├── conf/
│   └── application-example.conf
├── bin/
│   ├── module_index_planner.sh
│   ├── spark2es_daily.sh
│   └── es_full_backfill.sh
├── sql/
│   ├── module_index_rule.sql
│   └── elasticsearch/
│       ├── index_templates.json
│       └── alias_examples.json
├── src/main/resources/sql/
│   └── module-index-planner-c.sql
├── src/main/scala/com/example/sparkes/
│   ├── config/
│   ├── model/
│   ├── planner/
│   ├── validation/
│   └── writer/
└── src/test/
    ├── scala/
    └── bash/
```

实际包名统一使用 `com.example.sparkes`，方便交付方按组织规范整体替换。

## 5. 索引分层与命名

默认分层：

| 层级 | 累计文档量 | 存储方式 |
|---|---:|---|
| TAIL | `< 20,000,000` | 4 个共享索引 |
| MID | `20,000,000` 至 `100,000,000` | 8 个共享索引 |
| HEAD | `> 100,000,000` | 模块独立索引 |
| 超大 HEAD | `> 500,000,000` | 按 `doc_id` 拆成固定索引组 |

默认命名：

- Mid：`doc_meta_mid_000` 至 `doc_meta_mid_007`。
- Tail：`doc_meta_tail_000` 至 `doc_meta_tail_003`。
- Head：`doc_meta_head_<module_id>`。
- 超大 Head：`doc_meta_head_<module_id>_<bucket_no>`。
- 查询 alias：`doc_meta_module_<module_id>`。
- 写入异常索引：`doc_meta_write_error`。

所有阈值、共享索引数量和命名前缀均可配置。索引名称在写入前必须通过 Elasticsearch 小写索引名格式校验。

## 6. `module_index_rule` 状态模型

规则表每个 `module_id` 只保存一条当前有效规则，不引入版本表和发布视图。

字段：

| 字段 | 类型 | 含义 |
|---|---|---|
| `module_id` | string | 模块唯一标识 |
| `tier` | string | `HEAD`、`MID` 或 `TAIL` |
| `target_index` | string | Mid、Tail 或普通 Head 的固定物理索引 |
| `index_prefix` | string | 超大 Head 的物理索引前缀 |
| `bucket_count` | int | 超大 Head 的 Hash 桶数；其他类型为 1 |
| `doc_count` | long | 模块累计文档数 |
| `last_batch_id` | string | 最近一次成功累计的日批标识 |
| `enabled` | boolean | 规则是否允许写入 |
| `created_at` | timestamp | 规则创建时间 |
| `updated_at` | timestamp | 最近更新时间 |

必须满足：

- `module_id` 唯一且非空。
- `tier` 仅允许 `HEAD`、`MID`、`TAIL`。
- 普通规则的 `target_index` 非空。
- 超大 Head 的 `index_prefix` 非空且 `bucket_count > 1`。
- 已有模块的 `tier`、`target_index`、`index_prefix` 和 `bucket_count` 在 daily 模式中保持不变。

## 7. ModuleIndexPlanner

### 7.1 统一入口

主类参数包括：

```text
--mode init|daily
--planner-type greedy|sql
--source-table <database.table>
--rule-table <database.table>
--batch-id <业务批次标识>
--where <可选源表过滤条件>
--planner-sql <可选 SQL 文件 URI>
--allow-reinitialize true|false
```

`--planner-type` 默认值为 `greedy`。`daily` 模式必须传入 `--batch-id`。

### 7.2 init 模式

`init` 使用全量源表：

1. 统计所有有效 `module_id` 的文档量。
2. 按阈值计算 Head、Mid、Tail。
3. 通过所选规划器分配 Mid、Tail 共享索引。
4. 为 Head 生成独立或多桶索引规则。
5. 校验完整结果。
6. 覆盖写入规则表。

为防止误操作，规则表非空时 `init` 默认失败。只有显式传入 `--allow-reinitialize true` 时才允许重新初始化；该开关只用于人工受控操作。

### 7.3 daily 模式

`daily` 使用当天增量表或增量过滤条件：

1. 校验规则表存在且非空。
2. 按模块统计当批增量。
3. 只检查当前批次包含的模块：如果其规则全部带有当前 `last_batch_id`，判定该批次已经应用并整体跳过；如果均未带有则继续；如果仅部分带有则判定为部分应用并失败。
4. 已有模块只更新 `doc_count = old_count + increment`、`last_batch_id` 和 `updated_at`。
5. 新模块按当前可观察数据量分级，并由所选规划器分配。
6. 合并已有规则和新规则，校验后覆盖写回规则表。

批次幂等是规则表级保护：同一个 `batch_id` 必须作为一个整体应用。程序不允许规则表中仅部分记录已经带有当前批次标识；发现部分应用状态时直接失败，避免重复累计或静默跳过。

### 7.4 B 版 GreedyPlanner

Mid 和 Tail 分别独立分配：

1. 计算各共享索引已有累计负载。
2. 新模块按 `doc_count` 降序、`module_id` 升序进行确定性排序。
3. 每次把模块放入当前累计负载最小的索引。
4. 负载相同时选择索引名最小者。
5. 更新内存中的索引负载后继续分配。

该算法不移动已有模块，优先保证增量场景的映射稳定性。

### 7.5 C 版 SqlPlanner

C 版实现与 B 版相同的输入输出接口和状态语义，仅替换新模块的 Mid、Tail 分配算法。

默认 SQL 位于：

```text
src/main/resources/sql/module-index-planner-c.sql
```

程序优先读取 `--planner-sql` 指定的本地或 Hadoop FileSystem URI；未指定时从 JAR classpath 加载默认 SQL。外部 SQL 必须返回统一的规划结果 schema，不能自行写表。

SQL 通过按 `doc_count` 降序排名后对共享索引数取模，实现确定性的近似均衡。程序负责：

- 注册已校验的输入临时视图。
- 向 SQL 提供受控参数。
- 检查 SQL 输出 schema。
- 执行与 B 版相同的结果校验和规则表写入。

表名、列名和数值参数在注入 SQL 前必须进行白名单校验，避免任意 SQL 文本由普通命令行参数进入模板。

## 8. Spark2Es

### 8.1 输入和参数

主类支持：

```text
--source-table <database.table>
--rule-table <database.table>
--where <可选过滤条件>
--batch-id <可选铺底批次 0..127>
--dry-run true|false
--write-partitions <分区数>
--error-index <异常索引>
```

Elasticsearch 连接和批量写入参数由外部配置传入，命令行优先于环境变量，环境变量优先于默认值。密码不写入仓库，不打印到日志。

### 8.2 路由数据流

```text
源表过滤
  → 可选铺底 Hash 批次过滤
  → Broadcast Join module_index_rule
  → 计算 es_target_index
  → 业务数据与异常数据分流
  → Dry Run 分布输出或写入 Elasticsearch
```

路由规则：

- Mid、Tail、普通 Head 直接使用 `target_index`。
- 超大 Head 使用 `pmod(xxhash64(doc_id), bucket_count)` 计算桶号。
- 桶号补齐三位并拼接到 `index_prefix`。
- 只消费 `enabled=true` 的规则。

业务数据动态写入：

```scala
.saveToEs(
  "{es_target_index}",
  esOptions + ("es.mapping.exclude" -> "es_target_index")
)
```

固定配置：

```text
es.mapping.id=doc_id
es.write.operation=index
es.mapping.exclude=es_target_index
```

### 8.3 异常处理

以下数据进入错误分流：

- `module_id` 为空。
- 未匹配规则。
- 规则被禁用。
- 目标索引为空或非法。
- 超大 Head 桶配置非法。

`doc_id` 是 Hudi 主键，正常情况下不为空；程序仍把空值视为不可重试的错误数据。

错误记录包含原始标识、`error_reason`、作业批次和时间。错误数据写入 `doc_meta_write_error`。若错误数超过 10,000 条或错误比例超过 0.1%，整个作业失败；阈值可配置。低于阈值时业务数据继续写入，避免少量脏数据阻断整批。

Dry Run 不连接 Elasticsearch，只输出按目标索引汇总的数据量和错误分布。

## 9. 全量铺底

全量铺底以 `doc_id` 的 MD5 前四位拆成 128 个闭区间：

```text
batch 0   = 0000..01ff
batch 1   = 0200..03ff
...
batch 127 = fe00..ffff
```

`Spark2Es` 只接收 `--batch-id`，并在内部计算区间，避免调度侧同时维护起止边界。

`es_full_backfill.sh` 行为：

- 未传 `--batch-id` 时顺序执行 0 至 127。
- 传入时只执行指定批次。
- 每批独立运行一次 `spark-submit`。
- 每批日志写入独立文件。
- 某批失败后记录失败批次并继续。
- 首轮结束后按原顺序将失败批次单独补跑一次。
- 最终仍有失败批次时脚本返回非零状态。
- 命令行参数优先于环境变量，环境变量优先于默认值。

若源表没有可裁剪的 Hash 分区，应先一次性生成按 128 个 bucket 分区的临时铺底表，避免 128 次全表扫描。该准备步骤写入 README，不由铺底脚本自动创建数据副本。

## 10. Elasticsearch 模板与 Alias

项目提供 Elasticsearch 7.17 composable index template 示例：

- Mid 默认 5 个 primary shard、1 个 replica。
- Tail 默认 2 个 primary shard、1 个 replica。
- 目标为单个 primary shard 约 20 GB，并在 25 GB 前准备扩容。
- Mapping 由使用方替换为真实业务 mapping，Mid、Tail 保持一致。

Alias 规则：

- Head alias 指向模块独立索引或多个固定 Hash 索引。
- Mid、Tail alias 指向对应共享索引，并带精确的 `module_id` filter。
- Alias 只服务查询；Spark 始终直接写物理索引。

模板和 alias 文件是示例请求，不由构建或测试自动发送到 Elasticsearch。

## 11. 配置与安全

参数优先级统一为：

```text
命令行参数 > 环境变量 > 默认值
```

配置分为：

- 作业配置：源表、规则表、模式、规划器、批次和过滤条件。
- Spark 提交配置：master、deploy mode、executor cores、executor memory、队列和 JAR 路径。
- Elasticsearch 配置：nodes、port、SSL、WAN 模式、批次大小和超时。

示例配置只包含无敏感默认值。认证信息仅通过运行环境注入。日志必须对名称包含 `password`、`secret`、`token` 的参数进行脱敏。

## 12. 一致性与失败策略

规则表写入采用“生成完整新 DataFrame、完整校验、再覆盖”的方式。项目不宣称 Hive 表覆盖具有跨系统事务能力，因此：

- 规划任务和 Spark2Es 写入任务不可并发更新规则。
- 调度必须确保规则规划成功后再启动 ES 写入。
- daily 发现部分批次应用状态时停止，要求人工从可信快照恢复规则表。
- 规则更新失败时不得继续写 ES。
- Spark2Es 在启动时缓存本次作业使用的规则快照，单次作业中不重新加载规则。

## 13. 测试与验证

单元测试覆盖：

- 参数解析和优先级。
- Head、Mid、Tail 边界值。
- 超大 Head 桶数和索引名。
- B 版贪心分配的均衡性与确定性。
- C 版 SQL 的 classpath 加载、外部文件覆盖和 schema 校验。
- init 非空表保护。
- daily 累计、重复批次和部分应用保护。
- 已有模块路由稳定性。
- 新模块规划。
- Broadcast Join 后的动态索引路由。
- 异常数据分流和错误阈值。
- 0、1、127 批的 Hash 区间。

脚本测试覆盖：

- Shell 语法。
- 未传批次时执行 128 批。
- 传批次时仅执行一批。
- 单批失败后继续执行。
- 失败批次最终补跑。
- 最终失败状态传播。
- 命令行、环境变量和默认值优先级。

验证命令：

```bash
mvn test
bash src/test/bash/es_full_backfill_test.sh
```

如果本机缺少 Maven、Scala 或 Spark，仍执行所有可用的静态检查和 Shell 测试，并在交付说明中明确未执行项。

## 14. Git 交付

当前仓库已经初始化但尚无提交。设计文档先独立提交；实现阶段按以下逻辑形成可审查的提交：

1. Maven 骨架、模型和配置。
2. 测试及 B/C 规划器实现。
3. Spark2Es 与异常分流。
4. 日批和铺底脚本。
5. Elasticsearch 示例与 README。

提交中不包含构建产物、日志、认证信息或本地 IDE 文件。

## 15. 验收标准

交付满足以下条件：

- 项目可以由 Maven 解析，代码目标为 Scala 2.12 和 Spark 3.x。
- B、C 规划器通过同一主类和 `--planner-type` 切换。
- 两种规划器输出相同 schema，并共享状态更新和校验逻辑。
- daily 重跑相同批次不会重复累计。
- 已有模块在 daily 中不会改变物理索引映射。
- Spark2Es 能为 Head、Mid、Tail 和超大 Head 生成正确目标索引。
- 动态写入资源保留 `{es_target_index}` 语义，辅助字段不进入 `_source`。
- 铺底脚本满足顺序执行、失败继续和最终补跑要求。
- README 给出 init、daily、Dry Run、单批铺底和完整铺底示例。
- 所有能在当前环境执行的测试通过；不能执行的测试明确列出原因。
