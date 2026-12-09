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
    FROM (
        SELECT module_id, doc_count, tier,
               CASE WHEN tier = 'MID' THEN ${mid_index_count} ELSE ${tail_index_count} END AS pool_size
        FROM planner_new_modules
    ) module_inputs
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
)
SELECT module_id, doc_count, tier,
       format_string('%s_%s_%0${shared_index_digits}d', '${index_root}', lower(tier), bucket_no) AS target_index
FROM shared_allocated
