CREATE TABLE IF NOT EXISTS default.module_index_rule (
  module_id STRING COMMENT 'Unique module identifier',
  tier STRING COMMENT 'Routing tier: HEAD, MID, or TAIL',
  target_index STRING COMMENT 'Fixed physical index for non-bucketed rules',
  index_prefix STRING COMMENT 'Physical index prefix for bucketed HEAD rules',
  bucket_count INT COMMENT 'Hash bucket count; 1 for non-bucketed rules',
  doc_count BIGINT COMMENT 'Cumulative document count for the module',
  last_batch_id STRING COMMENT 'Most recently applied daily batch identifier',
  enabled BOOLEAN COMMENT 'Whether writes are allowed for this rule',
  created_at TIMESTAMP COMMENT 'Rule creation time',
  updated_at TIMESTAMP COMMENT 'Most recent rule update time'
)
COMMENT 'Current module-to-Elasticsearch-index routing rules'
STORED AS PARQUET;
