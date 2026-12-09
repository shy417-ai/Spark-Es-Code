-- ============================================================================
-- 方案 C：单表 Daily doc_count 累加版
--
-- 持久化对象：module_index_rule
-- 输入表：当天增量表，要求每条记录代表一条新增文档
--
-- 执行方式：
-- spark-sql \
--   --hiveconf source_table=ods.non_structured_metadata_daily \
--   -f module_index_planner_C_daily.sql
--
-- 说明：
-- 1. 已有模块保持 tier、target_index、index_prefix 和 bucket 配置不变。
-- 2. 已有模块 doc_count = 历史 doc_count + 当日增量数量。
-- 3. 新模块沿用 Plan C 的 Head/Mid/Tail 分级和蛇形分配逻辑。
-- 4. 不包含 init、batch_id 和重复执行保护；同一批数据重复执行会重复累加。
-- ============================================================================

-- ----------------------------------------------------------------------------
-- 1. 唯一持久化规则表
-- ----------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS module_index_rule (
    module_id      STRING COMMENT '业务模块 ID',
    tier           STRING COMMENT 'HEAD/MID/TAIL',
    target_index   STRING COMMENT '单索引名称；Head Hash 索引组为空',
    index_prefix   STRING COMMENT '索引名称或 Hash 索引前缀',
    bucket_no      INT COMMENT 'Mid/Tail 共享索引编号；Head 为空',
    bucket_count   INT COMMENT 'Head Hash 桶数量；普通规则为 1',
    doc_count      BIGINT COMMENT '累计文档数量',
    enabled        BOOLEAN COMMENT '规则是否启用',
    updated_at     TIMESTAMP COMMENT '规则更新时间'
)
USING PARQUET;

-- ----------------------------------------------------------------------------
-- 2. 缓存执行前的规则快照
-- 避免 INSERT OVERWRITE 时直接读取正在覆盖的 module_index_rule。
-- ----------------------------------------------------------------------------

CREATE OR REPLACE TEMP VIEW tmp_existing_rule AS
SELECT
    module_id,
    tier,
    target_index,
    index_prefix,
    bucket_no,
    bucket_count,
    doc_count,
    enabled,
    updated_at
FROM module_index_rule;

CACHE TABLE tmp_existing_rule;

-- 触发缓存物化。
SELECT COUNT(1) AS existing_rule_count
FROM tmp_existing_rule;

-- ----------------------------------------------------------------------------
-- 3. 统计当日各模块增量
-- ----------------------------------------------------------------------------

CREATE OR REPLACE TEMP VIEW tmp_daily_module_stat AS
SELECT
    TRIM(CAST(module_id AS STRING)) AS module_id,
    COUNT(1) AS daily_doc_count
FROM ${hiveconf:source_table}
WHERE module_id IS NOT NULL
  AND TRIM(CAST(module_id AS STRING)) <> ''
GROUP BY TRIM(CAST(module_id AS STRING));

-- ----------------------------------------------------------------------------
-- 4. 已有模块累加 doc_count，索引路由字段保持不变
-- ----------------------------------------------------------------------------

CREATE OR REPLACE TEMP VIEW tmp_existing_rule_updated AS
SELECT
    r.module_id,
    r.tier,
    r.target_index,
    r.index_prefix,
    r.bucket_no,
    r.bucket_count,
    r.doc_count + COALESCE(d.daily_doc_count, 0) AS doc_count,
    r.enabled,
    CASE
        WHEN d.module_id IS NOT NULL THEN current_timestamp()
        ELSE r.updated_at
    END AS updated_at
FROM tmp_existing_rule r
LEFT JOIN tmp_daily_module_stat d
    ON r.module_id = d.module_id;

-- ----------------------------------------------------------------------------
-- 5. 找出新增模块并进行分级、排序
-- Tail：< 2000 万
-- Mid ：2000 万～1 亿
-- Head：> 1 亿
-- ----------------------------------------------------------------------------

CREATE OR REPLACE TEMP VIEW tmp_new_module_rank AS
SELECT
    module_id,
    doc_count,
    tier,
    pool_size,
    row_number() OVER (
        PARTITION BY tier
        ORDER BY doc_count DESC, module_id ASC
    ) - 1 AS module_rank
FROM (
    SELECT
        d.module_id,
        d.daily_doc_count AS doc_count,
        CASE
            WHEN d.daily_doc_count > 100000000 THEN 'HEAD'
            WHEN d.daily_doc_count >= 20000000 THEN 'MID'
            ELSE 'TAIL'
        END AS tier,
        CASE
            WHEN d.daily_doc_count > 100000000 THEN 1
            WHEN d.daily_doc_count >= 20000000 THEN 8
            ELSE 4
        END AS pool_size
    FROM tmp_daily_module_stat d
    LEFT ANTI JOIN tmp_existing_rule r
        ON d.module_id = r.module_id
) new_module;

-- ----------------------------------------------------------------------------
-- 6. 为新增模块生成索引规则
-- Mid/Tail 使用蛇形轮询：0→N-1、N-1→0。
-- ----------------------------------------------------------------------------

CREATE OR REPLACE TEMP VIEW tmp_new_module_rule AS
SELECT
    module_id,
    tier,
    CASE
        WHEN tier = 'HEAD' AND doc_count <= 500000000
            THEN CONCAT(
                'doc_meta_head_',
                LOWER(REGEXP_REPLACE(module_id, '[^a-zA-Z0-9_-]', '_'))
            )
        WHEN tier = 'HEAD' THEN NULL
        WHEN tier = 'MID'
            THEN CONCAT('doc_meta_mid_', LPAD(CAST(bucket_no AS STRING), 2, '0'))
        ELSE CONCAT('doc_meta_tail_', LPAD(CAST(bucket_no AS STRING), 2, '0'))
    END AS target_index,
    CASE
        WHEN tier = 'HEAD'
            THEN CONCAT(
                'doc_meta_head_',
                LOWER(REGEXP_REPLACE(module_id, '[^a-zA-Z0-9_-]', '_'))
            )
        WHEN tier = 'MID'
            THEN CONCAT('doc_meta_mid_', LPAD(CAST(bucket_no AS STRING), 2, '0'))
        ELSE CONCAT('doc_meta_tail_', LPAD(CAST(bucket_no AS STRING), 2, '0'))
    END AS index_prefix,
    CASE WHEN tier = 'HEAD' THEN CAST(NULL AS INT) ELSE bucket_no END AS bucket_no,
    CASE
        WHEN tier = 'HEAD' AND doc_count > 500000000
            THEN CAST(CEIL(doc_count / 500000000.0) AS INT)
        ELSE 1
    END AS bucket_count,
    doc_count,
    true AS enabled,
    current_timestamp() AS updated_at
FROM (
    SELECT
        module_id,
        doc_count,
        tier,
        CASE
            WHEN tier = 'HEAD' THEN CAST(NULL AS INT)
            WHEN PMOD(CAST(FLOOR(module_rank / pool_size) AS BIGINT), 2) = 0
                THEN CAST(PMOD(module_rank, pool_size) AS INT)
            ELSE CAST(pool_size - 1 - PMOD(module_rank, pool_size) AS INT)
        END AS bucket_no
    FROM tmp_new_module_rank
) allocated;

-- ----------------------------------------------------------------------------
-- 7. 合并已有规则与新增规则，并缓存最终结果
-- ----------------------------------------------------------------------------

CREATE OR REPLACE TEMP VIEW tmp_final_rule AS
SELECT
    module_id,
    tier,
    target_index,
    index_prefix,
    bucket_no,
    bucket_count,
    doc_count,
    enabled,
    updated_at
FROM tmp_existing_rule_updated

UNION ALL

SELECT
    module_id,
    tier,
    target_index,
    index_prefix,
    bucket_no,
    bucket_count,
    doc_count,
    enabled,
    updated_at
FROM tmp_new_module_rule;

CACHE TABLE tmp_final_rule;

-- 触发最终结果缓存物化，彻底断开对原规则表的读取依赖。
SELECT COUNT(1) AS final_rule_count
FROM tmp_final_rule;

-- ----------------------------------------------------------------------------
-- 8. 覆盖规则表
-- ----------------------------------------------------------------------------

INSERT OVERWRITE TABLE module_index_rule
SELECT
    module_id,
    tier,
    target_index,
    index_prefix,
    bucket_no,
    bucket_count,
    doc_count,
    enabled,
    updated_at
FROM tmp_final_rule;

UNCACHE TABLE IF EXISTS tmp_final_rule;
UNCACHE TABLE IF EXISTS tmp_existing_rule;

-- ============================================================================
-- 9. 结果校验
-- ============================================================================

-- 校验 1：异常明细。正常情况下返回 0 行。
SELECT
    'DUPLICATE_MODULE' AS check_type,
    module_id,
    COUNT(1) AS check_value
FROM module_index_rule
GROUP BY module_id
HAVING COUNT(1) > 1

UNION ALL

SELECT
    'MISSING_DAILY_MODULE' AS check_type,
    d.module_id,
    CAST(1 AS BIGINT) AS check_value
FROM tmp_daily_module_stat d
LEFT ANTI JOIN module_index_rule r
    ON d.module_id = r.module_id

UNION ALL

SELECT
    'INVALID_TARGET_INDEX' AS check_type,
    module_id,
    CAST(1 AS BIGINT) AS check_value
FROM module_index_rule
WHERE (tier = 'MID' AND target_index NOT RLIKE '^doc_meta_mid_0[0-7]$')
   OR (tier = 'TAIL' AND target_index NOT RLIKE '^doc_meta_tail_0[0-3]$')
   OR (tier = 'HEAD' AND bucket_count = 1 AND target_index IS NULL)
   OR (tier = 'HEAD' AND bucket_count > 1 AND target_index IS NOT NULL);

-- 校验 2：本次增量处理情况。
SELECT
    COUNT(1) AS daily_module_count,
    SUM(daily_doc_count) AS daily_doc_count
FROM tmp_daily_module_stat;

-- 校验 3：Head/Mid/Tail 累计分布。
SELECT
    tier,
    COUNT(1) AS module_count,
    SUM(doc_count) AS doc_count
FROM module_index_rule
GROUP BY tier
ORDER BY tier;

-- 校验 4：Mid/Tail 各共享索引累计负载。
SELECT
    tier,
    target_index,
    COUNT(1) AS module_count,
    SUM(doc_count) AS doc_count
FROM module_index_rule
WHERE tier IN ('MID', 'TAIL')
GROUP BY tier, target_index
ORDER BY tier, target_index;
