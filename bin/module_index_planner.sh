#!/usr/bin/env bash

set -euo pipefail

project_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)

usage() {
  cat <<'USAGE'
Usage: module_index_planner.sh --mode init|daily --source-table TABLE --batch-id ID

Runs the standalone Plan B class com.example.esplanner.ModuleIndexPlannerB.
Options: --rule-table (module_index_rule), --mid-buckets (8), --tail-buckets (4).
The launcher also accepts --mid-index-count and --tail-index-count as aliases.
Environment defaults: MODE, SOURCE_TABLE, BATCH_ID, RULE_TABLE, MID_BUCKETS, TAIL_BUCKETS.
Submit controls: SPARK_SUBMIT, APP_JAR.
USAGE
}

mode=${MODE-init}
source_table=${SOURCE_TABLE-}
rule_table=${RULE_TABLE-module_index_rule}
batch_id=${BATCH_ID-}
mid_buckets=${MID_BUCKETS-${MID_INDEX_COUNT-8}}
tail_buckets=${TAIL_BUCKETS-${TAIL_INDEX_COUNT-4}}

while (($#)); do
  case "$1" in
    --help|-h) usage; exit 0 ;;
    --mode|--source-table|--rule-table|--batch-id|--mid-buckets|--tail-buckets|--mid-index-count|--tail-index-count|--planner-type)
      (($# >= 2)) && [[ "$2" != --* ]] || { printf 'Missing value for %s\n' "$1" >&2; exit 2; }
      case "$1" in
        --mode) mode=$2 ;;
        --source-table) source_table=$2 ;;
        --rule-table) rule_table=$2 ;;
        --batch-id) batch_id=$2 ;;
        --mid-buckets|--mid-index-count) mid_buckets=$2 ;;
        --tail-buckets|--tail-index-count) tail_buckets=$2 ;;
        --planner-type)
          case "$2" in
            [bB]|greedy) ;;
            *) printf '%s\n' 'This launcher runs standalone Plan B.' >&2; exit 2 ;;
          esac ;;
      esac
      shift 2 ;;
    *) printf 'Unknown Plan B option: %s\n' "$1" >&2; exit 2 ;;
  esac
done

if [[ -z "$source_table" || -z "$batch_id" ]]; then
  printf '%s\n' '--source-table and --batch-id are required.' >&2
  exit 2
fi

exec "${SPARK_SUBMIT-spark-submit}" --class com.example.esplanner.ModuleIndexPlannerB \
  "${APP_JAR-$project_root/planner-b/target/planner-b-1.0.0-SNAPSHOT-shaded.jar}" \
  --mode "$mode" --source-table "$source_table" --rule-table "$rule_table" \
  --batch-id "$batch_id" --mid-buckets "$mid_buckets" --tail-buckets "$tail_buckets"
