#!/usr/bin/env bash

set -euo pipefail

project_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
templates="$project_root/sql/elasticsearch/index_templates.json"
aliases="$project_root/sql/elasticsearch/alias_examples.json"
readme="$project_root/README.md"
temp_dir=$(mktemp -d)
trap 'rm -rf "$temp_dir"' EXIT

fail() {
  printf 'FAIL: %s\n' "$*" >&2
  exit 1
}

require_file() {
  [[ -f "$1" ]] || fail "missing required file: $1"
}

extract_json_bodies() {
  local source=$1 prefix=$2
  awk -v output_dir="$temp_dir" -v file_prefix="$prefix" '
    /^# JSON body$/ {
      if (in_body) exit 2
      in_body = 1
      body_count += 1
      output = output_dir "/" file_prefix "-" body_count ".json"
      next
    }
    /^# End JSON body$/ {
      if (!in_body) exit 3
      in_body = 0
      next
    }
    in_body { print > output }
    END {
      if (in_body || body_count == 0) exit 4
    }
  ' "$source" || fail "JSON bodies in $source must use complete # JSON body markers"
}

assert_json_bodies_parse() {
  local prefix=$1 body
  shopt -s nullglob
  for body in "$temp_dir"/"$prefix"-*.json; do
    jq -e . "$body" >/dev/null || fail "invalid JSON body: $body"
  done
  shopt -u nullglob
}

require_file "$templates"
require_file "$aliases"
require_file "$readme"
extract_json_bodies "$templates" templates
extract_json_bodies "$aliases" aliases
assert_json_bodies_parse templates
assert_json_bodies_parse aliases

jq -e '
  .index_patterns == ["doc_meta_mid_*"] and
  .template.settings.number_of_shards == 5 and
  .template.settings.number_of_replicas == 1 and
  .template.settings.refresh_interval == "30s" and
  .template.mappings.properties.module_id.type == "keyword" and
  .template.mappings.properties.doc_id.type == "keyword"
' "$temp_dir/templates-1.json" >/dev/null || fail "Mid template must define the ES 7.17 shard, refresh, and placeholder mapping defaults"

jq -e '
  .index_patterns == ["doc_meta_tail_*"] and
  .template.settings.number_of_shards == 2 and
  .template.settings.number_of_replicas == 1 and
  .template.settings.refresh_interval == "30s" and
  .template.mappings.properties.module_id.type == "keyword" and
  .template.mappings.properties.doc_id.type == "keyword"
' "$temp_dir/templates-2.json" >/dev/null || fail "Tail template must define the ES 7.17 shard, refresh, and placeholder mapping defaults"

for expected in \
  '--tail-upper-exclusive=20000000' \
  '--mid-upper-inclusive=100000000' \
  '--huge-head-threshold-exclusive=500000000' \
  '--docs-per-head-bucket=500000000' \
  '--mid-index-count=8' \
  '--tail-index-count=4' \
  '--index-root=doc_meta' \
  'CLI option > upper-case environment variable' \
  'Runner controls are environment-only' \
  'They are not CLI flags' \
  'SPARK_SUBMIT=spark-submit' \
  'APP_JAR=target/spark-es-toolkit-1.0.0-SNAPSHOT-shaded.jar' \
  'LOG_DIR=logs/es_backfill' \
  'module_index_planner.sh --mode init --planner-type greedy' \
  'module_index_planner.sh --mode daily --batch-id' \
  '--planner-type sql' \
  '--planner-sql' \
  'spark2es_daily.sh --dry-run true' \
  'spark2es_daily.sh --dry-run false' \
  'es_full_backfill.sh --batch-id 0' \
  'es_full_backfill.sh' \
  'mvn test'; do
  grep -F -- "$expected" "$readme" >/dev/null || fail "README missing required command: $expected"
done

printf 'assets_test: PASS\n'
