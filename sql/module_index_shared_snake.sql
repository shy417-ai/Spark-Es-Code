-- MID and TAIL allocation from the saved Daily SQL.
-- ModuleIndexPlanner handles existing rules, batch markers, and table writes.
WITH ranked AS (
  SELECT module_id, doc_count, tier,
         row_number() OVER (PARTITION BY tier ORDER BY doc_count DESC, module_id ASC) - 1 AS position,
         CASE WHEN tier = 'MID' THEN ${mid_index_count} ELSE ${tail_index_count} END AS bucket_count
  FROM planner_new_modules
), offsets AS (
  SELECT *, pmod(position, 2 * bucket_count) AS offset_in_cycle FROM ranked
)
SELECT module_id, doc_count, tier,
       format_string('%s_%s_%0${shared_index_digits}d', '${index_root}', lower(tier),
         CASE WHEN offset_in_cycle < bucket_count THEN offset_in_cycle
              ELSE 2 * bucket_count - offset_in_cycle - 1 END) AS target_index
FROM offsets
