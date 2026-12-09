-- Run in the database selected by bin/module_index_planner_a.sh.
CREATE TABLE IF NOT EXISTS module_index_rule_a_snapshot (
  module_id STRING,
  tier STRING,
  target_index STRING,
  index_prefix STRING,
  bucket_count INT,
  doc_count BIGINT,
  last_batch_id STRING,
  enabled BOOLEAN,
  created_at TIMESTAMP,
  updated_at TIMESTAMP,
  version_id STRING,
  base_version STRING
)
PARTITIONED BY (snapshot_id STRING)
STORED AS PARQUET;

CREATE TABLE IF NOT EXISTS module_index_rule_a_publication (
  module_id STRING,
  tier STRING,
  target_index STRING,
  index_prefix STRING,
  bucket_count INT,
  doc_count BIGINT,
  last_batch_id STRING,
  enabled BOOLEAN,
  created_at TIMESTAMP,
  updated_at TIMESTAMP,
  version_id STRING,
  base_version STRING
)
PARTITIONED BY (release_no BIGINT)
STORED AS PARQUET;

CREATE VIEW IF NOT EXISTS module_index_rule_a_current AS
SELECT rules.module_id, rules.tier, rules.target_index, rules.index_prefix, rules.bucket_count,
       rules.doc_count, rules.last_batch_id, rules.enabled, rules.created_at, rules.updated_at
FROM module_index_rule_a_publication rules
JOIN (SELECT MAX(release_no) AS release_no FROM module_index_rule_a_publication) current_release
  ON rules.release_no = current_release.release_no;
