#!/usr/bin/env bash

set -euo pipefail

script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)

usage() {
  cat <<'USAGE'
Usage: es_full_backfill.sh [writer options] [spark-submit options]

Runs Spark2Es sequentially for batches 0 through 127, then retries failed
batches once. --batch-id limits the run to one batch. Writer and Spark options
are passed to spark2es_daily.sh. Use that script's --help for the full list.

Defaults: LOG_DIR=logs/es_backfill, SPARK_SUBMIT=spark-submit,
APP_JAR=target/spark-es-toolkit-1.0.0-SNAPSHOT-shaded.jar,
--source-table=default.source_table, --rule-table=default.module_index_rule,
--dry-run=false, --write-partitions=1, --error-index=module_index_error,
--error-count-threshold=0, --error-ratio-threshold=0.0.
--log-root sets the log path and --run-id adds a subdirectory for the run.
USAGE
}

batch_id=${BATCH_ID-}
run_id=${RUN_ID-}
log_dir=${LOG_DIR-${LOG_ROOT-logs/es_backfill}}
forwarded=()
seen='|'
while (($#)); do
  if [[ "$1" == --help || "$1" == -h ]]; then usage; exit 0; fi
  option=${1//_/-}
  (($# >= 2)) && [[ "$2" != --* ]] || { printf 'Missing value for %s\n' "$option" >&2; exit 2; }
  case "$option" in
    --batch-id|--run-id|--log-root)
      case "$seen" in *"|$option|"*) printf 'Duplicate option: %s\n' "$option" >&2; exit 2;; esac
      seen+="$option|"
      case "$option" in
        --batch-id) batch_id=$2 ;;
        --run-id) run_id=$2 ;;
        --log-root) log_dir=$2 ;;
      esac
      ;;
    --source-table|--rule-table|--where|--dry-run|--write-partitions|--partitions|--error-index|--error-count-threshold|--max-error-count|--error-ratio-threshold|--max-error-rate|--es-nodes|--es-port|--es-net-ssl|--es-nodes-wan-only|--es-batch-size-entries|--batch-entries|--es-batch-size-bytes|--es-http-timeout|--master|--deploy-mode|--queue|--driver-cores|--driver-memory|--executor-instances|--executor-cores|--executor-memory|--connector-jar|--jars|--app-jar|--main-class|--conf)
      forwarded+=("$option" "$2")
      ;;
    *) printf 'Unknown option: %s\n' "$option" >&2; exit 2 ;;
  esac
  shift 2
done

start=0
end=127
if [[ -n "$batch_id" ]]; then
  [[ "$batch_id" =~ ^[0-9]{1,3}$ ]] && (( 10#$batch_id <= 127 )) ||
    { printf '%s\n' '--batch-id must be an integer between 0 and 127' >&2; exit 2; }
  start=$((10#$batch_id))
  end=$start
fi
if [[ -n "$run_id" ]]; then
  [[ "$run_id" =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]] ||
    { printf '%s\n' '--run-id must be a single directory name' >&2; exit 2; }
  log_dir="$log_dir/$run_id"
fi
mkdir -p -- "$log_dir"

summary_log="$log_dir/summary.log"
failed_initial="$log_dir/failed_initial.txt"
failed_final="$log_dir/failed_final.txt"
: > "$summary_log"
: > "$failed_initial"
: > "$failed_final"

log_summary() {
  printf '[%s] %s\n' "$(date '+%Y-%m-%d %H:%M:%S')" "$*" | tee -a "$summary_log"
}

run_attempt() {
  local id=$1 attempt=$2 log_file hash_range batch_label
  local -a status
  log_file="$log_dir/batch-$id-attempt-$attempt.log"
  printf -v hash_range '%04x-%04x' "$((id * 512))" "$((id * 512 + 511))"
  batch_label="${run_id:-backfill}_batch_${id}_attempt_${attempt}"
  log_summary "BATCH_START batch_id=$id hash_range=$hash_range attempt=$attempt log=$log_file"

  "$script_dir/spark2es_daily.sh" ${forwarded[@]+"${forwarded[@]}"} \
    --conf spark.yarn.submit.waitAppCompletion=true --batch-id "$id" --job-id "$batch_label" 2>&1 | tee "$log_file"
  status=("${PIPESTATUS[@]}")
  if ((status[1] != 0)); then
    printf 'Could not write batch log: %s\n' "$log_file" >&2
    exit 1
  fi
  log_summary "BATCH_END batch_id=$id attempt=$attempt exit_code=${status[0]}"
  return "${status[0]}"
}

failed=()
for ((id = start; id <= end; id++)); do
  if ! run_attempt "$id" 1; then
    failed+=("$id")
    printf '%s\n' "$id" >> "$failed_initial"
  fi
done

remaining=()
for id in ${failed[@]+"${failed[@]}"}; do
  if ! run_attempt "$id" 2; then
    remaining+=("$id")
    printf '%s\n' "$id" >> "$failed_final"
  fi
done

if [[ -s "$failed_final" ]]; then
  log_summary "FINAL_STATUS=FAILED Failed batch IDs: ${remaining[*]}" >&2
  exit 1
fi
log_summary 'FINAL_STATUS=SUCCESS'
