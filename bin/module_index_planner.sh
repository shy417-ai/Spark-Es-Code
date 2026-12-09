#!/usr/bin/env bash

set -euo pipefail

usage() {
  cat <<'EOF'
Usage: module_index_planner.sh [planner options]

Runs com.example.sparkes.planner.ModuleIndexPlanner through spark-submit.
Each setting uses CLI > environment > default precedence.
Planner types: b (greedy) and c (sql). Use module_index_planner_a.sh for A.

Defaults: SPARK_SUBMIT=spark-submit, APP_JAR=target/spark-es-toolkit-1.0.0-SNAPSHOT-shaded.jar,
--mode=init, --planner-type=greedy, --source-table=default.source_table,
--rule-table=default.module_index_rule, --allow-reinitialize=false,
--tail-upper-exclusive=20000000, --mid-upper-inclusive=100000000,
--huge-head-threshold-exclusive=500000000, --docs-per-head-bucket=500000000,
--mid-index-count=8, --tail-index-count=4, --index-root=doc_meta.

Optional settings: --batch-id, --where, --planner-sql. Environment names are
the upper-case flag names with hyphens replaced by underscores.
EOF
}

is_positive_integer() { [[ "$1" =~ ^[0-9]+$ ]] && (( 10#$1 > 0 )); }
require_positive() { is_positive_integer "$2" || { printf '%s must be a positive whole number\n' "$1" >&2; exit 2; }; }

mode=${MODE-init}; planner_type=${PLANNER_TYPE-greedy}; source_table=${SOURCE_TABLE-default.source_table}; rule_table=${RULE_TABLE-default.module_index_rule}
batch_id=${BATCH_ID-}; where=${WHERE-}; planner_sql=${PLANNER_SQL-}; allow_reinitialize=${ALLOW_REINITIALIZE-false}
tail_upper_exclusive=${TAIL_UPPER_EXCLUSIVE-20000000}; mid_upper_inclusive=${MID_UPPER_INCLUSIVE-100000000}; huge_head_threshold_exclusive=${HUGE_HEAD_THRESHOLD_EXCLUSIVE-500000000}; docs_per_head_bucket=${DOCS_PER_HEAD_BUCKET-500000000}; mid_index_count=${MID_INDEX_COUNT-8}; tail_index_count=${TAIL_INDEX_COUNT-4}; index_root=${INDEX_ROOT-doc_meta}
seen='|'
while (($#)); do
  case "$1" in
    --help) usage; exit 0 ;;
    --mode|--planner-type|--source-table|--rule-table|--batch-id|--where|--planner-sql|--allow-reinitialize|--tail-upper-exclusive|--mid-upper-inclusive|--huge-head-threshold-exclusive|--docs-per-head-bucket|--mid-index-count|--tail-index-count|--index-root)
      (($# >= 2)) || { printf 'Missing value for %s\n' "$1" >&2; exit 2; }
      case "$seen" in *"|$1|"*) printf 'Duplicate option: %s\n' "$1" >&2; exit 2;; esac
      seen+="$1|"
      case "$1" in
        --mode) mode=$2;; --planner-type) planner_type=$2;; --source-table) source_table=$2;; --rule-table) rule_table=$2;; --batch-id) batch_id=$2;; --where) where=$2;; --planner-sql) planner_sql=$2;; --allow-reinitialize) allow_reinitialize=$2;; --tail-upper-exclusive) tail_upper_exclusive=$2;; --mid-upper-inclusive) mid_upper_inclusive=$2;; --huge-head-threshold-exclusive) huge_head_threshold_exclusive=$2;; --docs-per-head-bucket) docs_per_head_bucket=$2;; --mid-index-count) mid_index_count=$2;; --tail-index-count) tail_index_count=$2;; --index-root) index_root=$2;;
      esac
      shift 2 ;;
    *) printf 'Unknown option: %s\n' "$1" >&2; exit 2 ;;
  esac
done
for pair in "--tail-upper-exclusive:$tail_upper_exclusive" "--mid-upper-inclusive:$mid_upper_inclusive" "--huge-head-threshold-exclusive:$huge_head_threshold_exclusive" "--docs-per-head-bucket:$docs_per_head_bucket" "--mid-index-count:$mid_index_count" "--tail-index-count:$tail_index_count"; do
  require_positive "${pair%%:*}" "${pair#*:}"
done
[[ "$allow_reinitialize" == true || "$allow_reinitialize" == false ]] || { printf '%s\n' '--allow-reinitialize must be true or false' >&2; exit 2; }

args=(--class com.example.sparkes.planner.ModuleIndexPlanner "${APP_JAR-target/spark-es-toolkit-1.0.0-SNAPSHOT-shaded.jar}" --mode "$mode" --planner-type "$planner_type" --source-table "$source_table" --rule-table "$rule_table" --allow-reinitialize "$allow_reinitialize" --tail-upper-exclusive "$tail_upper_exclusive" --mid-upper-inclusive "$mid_upper_inclusive" --huge-head-threshold-exclusive "$huge_head_threshold_exclusive" --docs-per-head-bucket "$docs_per_head_bucket" --mid-index-count "$mid_index_count" --tail-index-count "$tail_index_count" --index-root "$index_root")
[[ -n "$batch_id" ]] && args+=(--batch-id "$batch_id")
[[ -n "$where" ]] && args+=(--where "$where")
[[ -n "$planner_sql" ]] && args+=(--planner-sql "$planner_sql")
"${SPARK_SUBMIT-spark-submit}" "${args[@]}"
