WITH ranked AS (
  SELECT module_id, doc_count, tier,
         row_number() OVER (PARTITION BY tier ORDER BY doc_count DESC, module_id ASC) - 1 AS rn
  FROM planner_new_modules
)
SELECT module_id, doc_count, tier,
       CASE tier
         WHEN 'MID' THEN format_string('%s_mid_%0${shared_index_digits}d', '${index_root}', pmod(rn, ${mid_index_count}))
         WHEN 'TAIL' THEN format_string('%s_tail_%0${shared_index_digits}d', '${index_root}', pmod(rn, ${tail_index_count}))
       END AS target_index
FROM ranked
