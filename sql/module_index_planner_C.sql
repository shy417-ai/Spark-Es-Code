-- ============================================================================
-- 方案 C：单表验证版
--
-- 持久化对象：module_index_rule
-- 临时对象：仅用于本次 Spark SQL 计算，会话结束后自动消失
--
-- 执行方式：
-- spark-sql \
--   --hiveconf source_table=ods.non_structured_metadata \
--   -f module_index_planner_C.sql
--
-- 说明：
-- 1. 每次执行都会重新计算并覆盖 module_index_rule。
-- 2. Mid 使用 8 个共享索引，Tail 使用 4 个共享索引。
-- 3. Mid/Tail 按 doc_count 降序，逐个放入当前累计负载最小的共享索引。
-- 4. 当前版本用于验证规划结果，暂不处理历史映射保持、版本和发布。
-- ============================================================================

-- ----------------------------------------------------------------------------
-- 1. 创建唯一的持久化规则表
-- ----------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS module_index_rule (
    module_id      STRING COMMENT '业务模块 ID',
    tier           STRING COMMENT 'HEAD/MID/TAIL',
    target_index   STRING COMMENT '单索引名称；Head Hash 索引组为空',
    index_prefix   STRING COMMENT '索引名称或 Hash 索引前缀',
    bucket_no      INT COMMENT 'Mid/Tail 共享索引编号；Head 为空',
    bucket_count   INT COMMENT 'Head Hash 桶数量；普通规则为 1',
    doc_count      BIGINT COMMENT '模块文档数量',
    enabled        BOOLEAN COMMENT '规则是否启用',
    updated_at     TIMESTAMP COMMENT '规则生成时间'
)
USING PARQUET;

-- ----------------------------------------------------------------------------
-- 2. 模块统计、分级与排序
-- Tail：< 2000 万
-- Mid ：2000 万～1 亿
-- Head：> 1 亿
-- 相同数据量按 module_id 排序，保证重复执行结果一致。
-- ----------------------------------------------------------------------------

CREATE OR REPLACE TEMP VIEW tmp_module_rank AS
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
        module_id,
        doc_count,
        CASE
            WHEN doc_count > 100000000 THEN 'HEAD'
            WHEN doc_count >= 20000000 THEN 'MID'
            ELSE 'TAIL'
        END AS tier,
        CASE
            WHEN doc_count > 100000000 THEN 1
            WHEN doc_count >= 20000000 THEN 8
            ELSE 4
        END AS pool_size
    FROM (
        SELECT
            TRIM(CAST(module_id AS STRING)) AS module_id,
            COUNT(1) AS doc_count
        FROM ${hiveconf:source_table}
        WHERE module_id IS NOT NULL
          AND TRIM(CAST(module_id AS STRING)) <> ''
        GROUP BY TRIM(CAST(module_id AS STRING))
    ) module_stat
) module_tier;

-- ----------------------------------------------------------------------------
-- 3. 生成索引规则
-- Mid/Tail 使用 LPT 贪心分配：
--   1) 模块按 doc_count 降序；
--   2) 每次选择当前累计 doc_count 最小的桶；
--   3) 负载相同时选择 bucket_no 最小的桶，保证重复执行结果稳定。
-- Spark SQL 高阶函数 aggregate 保存并更新各桶的累计负载。
-- ----------------------------------------------------------------------------

CREATE OR REPLACE TEMP VIEW tmp_module_rule AS
WITH shared_module_array AS (
    SELECT
        tier,
        pool_size,
        array_sort(
            collect_list(
                named_struct(
                    'module_id', module_id,
                    'doc_count', doc_count
                )
            ),
            (left_module, right_module) ->
                CASE
                    WHEN left_module.doc_count > right_module.doc_count THEN -1
                    WHEN left_module.doc_count < right_module.doc_count THEN 1
                    WHEN left_module.module_id < right_module.module_id THEN -1
                    WHEN left_module.module_id > right_module.module_id THEN 1
                    ELSE 0
                END
        ) AS modules
    FROM tmp_module_rank
    WHERE tier IN ('MID', 'TAIL')
    GROUP BY tier, pool_size
),
shared_allocation_state AS (
    SELECT
        tier,
        aggregate(
            modules,
            named_struct(
                'bucket_loads',
                transform(
                    sequence(0, pool_size - 1),
                    bucket_number -> named_struct(
                        'load', CAST(0 AS BIGINT),
                        'bucket_no', CAST(bucket_number AS INT)
                    )
                ),
                'allocated_rules',
                CAST(
                    array() AS ARRAY<
                        STRUCT<module_id: STRING, doc_count: BIGINT, bucket_no: INT>
                    >
                )
            ),
            (state, current_module) -> named_struct(
                'bucket_loads',
                transform(
                    state.bucket_loads,
                    bucket ->
                        CASE
                            WHEN bucket.bucket_no =
                                element_at(array_sort(state.bucket_loads), 1).bucket_no
                            THEN named_struct(
                                'load', bucket.load + current_module.doc_count,
                                'bucket_no', bucket.bucket_no
                            )
                            ELSE bucket
                        END
                ),
                'allocated_rules',
                concat(
                    state.allocated_rules,
                    array(
                        named_struct(
                            'module_id', current_module.module_id,
                            'doc_count', current_module.doc_count,
                            'bucket_no',
                                element_at(array_sort(state.bucket_loads), 1).bucket_no
                        )
                    )
                )
            )
        ).allocated_rules AS allocated_rules
    FROM shared_module_array
),
shared_allocated AS (
    SELECT
        tier,
        allocated.module_id AS module_id,
        allocated.doc_count AS doc_count,
        allocated.bucket_no AS bucket_no
    FROM shared_allocation_state
    LATERAL VIEW explode(allocated_rules) exploded AS allocated
),
allocated AS (
    SELECT
        module_id,
        doc_count,
        tier,
        CAST(NULL AS INT) AS bucket_no
    FROM tmp_module_rank
    WHERE tier = 'HEAD'

    UNION ALL

    SELECT
        module_id,
        doc_count,
        tier,
        bucket_no
    FROM shared_allocated
)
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
FROM allocated;

-- ----------------------------------------------------------------------------
-- 4. 覆盖规则表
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
FROM tmp_module_rule;

-- ============================================================================
-- 5. 结果校验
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
    'MISSING_MODULE' AS check_type,
    s.module_id,
    CAST(1 AS BIGINT) AS check_value
FROM tmp_module_rank s
LEFT ANTI JOIN module_index_rule r
ON s.module_id = r.module_id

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

-- 校验 2：模块数量核对。
SELECT
    (SELECT COUNT(1) FROM tmp_module_rank) AS source_module_count,
    COUNT(1) AS rule_count,
    COUNT(DISTINCT module_id) AS distinct_rule_count
FROM module_index_rule;

-- 校验 3：查看 Head/Mid/Tail 总体分布。
SELECT
    tier,
    COUNT(1) AS module_count,
    SUM(doc_count) AS doc_count
FROM module_index_rule
GROUP BY tier
ORDER BY tier;

-- 校验 4：查看 Mid/Tail 各共享索引的负载。
SELECT
    tier,
    target_index,
    COUNT(1) AS module_count,
    SUM(doc_count) AS doc_count
FROM module_index_rule
WHERE tier IN ('MID', 'TAIL')
GROUP BY tier, target_index
ORDER BY tier, target_index;
