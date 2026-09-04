#!/usr/bin/env bash

set -euo pipefail

script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)

usage() {
  cat <<'EOF'
Usage: es_full_backfill.sh [writer options]

Runs Spark2Es sequentially for batches 0 through 127, then retries batches
that failed once. --batch-id limits the run to one batch. Writer options are
passed unchanged to spark2es_daily.sh and use CLI > environment > default precedence.

Defaults: LOG_DIR=logs/es_backfill, SPARK_SUBMIT=spark-submit,
APP_JAR=target/spark-es-toolkit-1.0.0-SNAPSHOT-shaded.jar,
--source-table=default.source_table, --rule-table=default.module_index_rule,
--dry-run=false, --write-partitions=1, --error-index=module_index_error,
--error-count-threshold=0, --error-ratio-threshold=0.0. Without --batch-id,
all batches 0..127 are run. Per-attempt output is saved as
batch-<id>-attempt-<n>.log.
EOF
}

batch_id=${BATCH_ID-}
forwarded=()
seen='|'
while (($#)); do
  case "$1" in
    --help) usage; exit 0 ;;
    --batch-id)
      (($# >= 2)) || { printf 'Missing value for --batch-id\n' >&2; exit 2; }
      case "$seen" in *"|$1|"*) printf 'Duplicate option: %s\n' "$1" >&2; exit 2;; esac
      seen+="$1|"
      batch_id=$2; shift 2 ;;
    --source-table|--rule-table|--where|--dry-run|--write-partitions|--error-index|--error-count-threshold|--error-ratio-threshold|--es-nodes|--es-port|--es-net-ssl|--es-nodes-wan-only|--es-batch-size-entries|--es-batch-size-bytes|--es-http-timeout)
      (($# >= 2)) || { printf 'Missing value for %s\n' "$1" >&2; exit 2; }
      case "$seen" in *"|$1|"*) printf 'Duplicate option: %s\n' "$1" >&2; exit 2;; esac
      seen+="$1|"
      forwarded+=("$1" "$2"); shift 2 ;;
    *) printf 'Unknown option: %s\n' "$1" >&2; exit 2 ;;
  esac
done
if [[ -n "$batch_id" ]]; then
  [[ "$batch_id" =~ ^[0-9]+$ ]] && (( 10#$batch_id <= 127 )) || { printf '%s\n' '--batch-id must be an integer between 0 and 127' >&2; exit 2; }
fi

log_dir=${LOG_DIR-logs/es_backfill}
mkdir -p -- "$log_dir"
[[ -d "$log_dir" ]] || { printf 'Log path is not a directory: %s\n' "$log_dir" >&2; exit 2; }

requested=()
if [[ -n "$batch_id" ]]; then
  requested=("$batch_id")
else
  for ((id = 0; id <= 127; id++)); do requested+=("$id"); done
fi

failed=()
run_attempt() {
  local id=$1 attempt=$2 log_file status
  log_file="$log_dir/batch-$id-attempt-$attempt.log"
  set +e
  "$script_dir/spark2es_daily.sh" "${forwarded[@]}" --batch-id "$id" 2>&1 | tee "$log_file"
  status=${PIPESTATUS[0]}
  set -e
  return "$status"
}

for id in "${requested[@]}"; do
  if ! run_attempt "$id" 1; then failed+=("$id"); fi
done

remaining=()
for id in "${failed[@]}"; do
  if ! run_attempt "$id" 2; then remaining+=("$id"); fi
done

if ((${#remaining[@]})); then
  printf 'Failed batch IDs: %s\n' "${remaining[*]}" >&2
  exit 1
fi
