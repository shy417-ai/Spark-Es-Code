#!/usr/bin/env bash

set -euo pipefail

usage() {
  cat <<'EOF'
Usage: spark2es_daily.sh [writer options]

Runs com.example.sparkes.writer.Spark2Es through spark-submit. Each setting
uses CLI > environment > default precedence.

Defaults: SPARK_SUBMIT=spark-submit, APP_JAR=target/spark-es-toolkit-1.0.0-SNAPSHOT-shaded.jar,
--source-table=default.source_table, --rule-table=default.module_index_rule,
--dry-run=false, --write-partitions=1, --error-index=module_index_error,
--error-count-threshold=0, --error-ratio-threshold=0.0.

Optional settings: --where, --batch-id, --es-nodes, --es-port, --es-net-ssl,
--es-nodes-wan-only, --es-batch-size-entries, --es-batch-size-bytes, --es-http-timeout.
Environment names are the upper-case flag names with hyphens replaced by underscores.
EOF
}

is_integer() { [[ "$1" =~ ^[0-9]+$ ]]; }
is_ratio() { [[ "$1" =~ ^([0-9]+)(\.[0-9]+)?$ ]] && awk -v value="$1" 'BEGIN { exit !(value >= 0 && value <= 1) }'; }
source_table=${SOURCE_TABLE-default.source_table}; rule_table=${RULE_TABLE-default.module_index_rule}; where=${WHERE-}; batch_id=${BATCH_ID-}; dry_run=${DRY_RUN-false}; write_partitions=${WRITE_PARTITIONS-1}; error_index=${ERROR_INDEX-module_index_error}; error_count_threshold=${ERROR_COUNT_THRESHOLD-0}; error_ratio_threshold=${ERROR_RATIO_THRESHOLD-0.0}
es_nodes=${ES_NODES-}; es_port=${ES_PORT-}; es_net_ssl=${ES_NET_SSL-}; es_nodes_wan_only=${ES_NODES_WAN_ONLY-}; es_batch_size_entries=${ES_BATCH_SIZE_ENTRIES-}; es_batch_size_bytes=${ES_BATCH_SIZE_BYTES-}; es_http_timeout=${ES_HTTP_TIMEOUT-}
seen='|'
while (($#)); do
  case "$1" in
    --help) usage; exit 0 ;;
    --source-table|--rule-table|--where|--batch-id|--dry-run|--write-partitions|--error-index|--error-count-threshold|--error-ratio-threshold|--es-nodes|--es-port|--es-net-ssl|--es-nodes-wan-only|--es-batch-size-entries|--es-batch-size-bytes|--es-http-timeout)
      (($# >= 2)) || { printf 'Missing value for %s\n' "$1" >&2; exit 2; }
      case "$seen" in *"|$1|"*) printf 'Duplicate option: %s\n' "$1" >&2; exit 2;; esac
      seen+="$1|"
      case "$1" in
        --source-table) source_table=$2;; --rule-table) rule_table=$2;; --where) where=$2;; --batch-id) batch_id=$2;; --dry-run) dry_run=$2;; --write-partitions) write_partitions=$2;; --error-index) error_index=$2;; --error-count-threshold) error_count_threshold=$2;; --error-ratio-threshold) error_ratio_threshold=$2;; --es-nodes) es_nodes=$2;; --es-port) es_port=$2;; --es-net-ssl) es_net_ssl=$2;; --es-nodes-wan-only) es_nodes_wan_only=$2;; --es-batch-size-entries) es_batch_size_entries=$2;; --es-batch-size-bytes) es_batch_size_bytes=$2;; --es-http-timeout) es_http_timeout=$2;;
      esac
      shift 2 ;;
    *) printf 'Unknown option: %s\n' "$1" >&2; exit 2 ;;
  esac
done
is_integer "$write_partitions" && (( 10#$write_partitions > 0 )) || { printf '%s\n' '--write-partitions must be positive' >&2; exit 2; }
is_integer "$error_count_threshold" || { printf '%s\n' '--error-count-threshold must be non-negative whole number' >&2; exit 2; }
is_ratio "$error_ratio_threshold" || { printf '%s\n' '--error-ratio-threshold must be a decimal between 0 and 1' >&2; exit 2; }
[[ "$dry_run" == true || "$dry_run" == false ]] || { printf '%s\n' '--dry-run must be true or false' >&2; exit 2; }
if [[ -n "$batch_id" ]]; then is_integer "$batch_id" && (( 10#$batch_id <= 127 )) || { printf '%s\n' '--batch-id must be an integer between 0 and 127' >&2; exit 2; }; fi

args=(--class com.example.sparkes.writer.Spark2Es "${APP_JAR-target/spark-es-toolkit-1.0.0-SNAPSHOT-shaded.jar}" --source-table "$source_table" --rule-table "$rule_table" --dry-run "$dry_run" --write-partitions "$write_partitions" --error-index "$error_index" --error-count-threshold "$error_count_threshold" --error-ratio-threshold "$error_ratio_threshold")
[[ -n "$where" ]] && args+=(--where "$where")
[[ -n "$batch_id" ]] && args+=(--batch-id "$batch_id")
[[ -n "$es_nodes" ]] && args+=(--es-nodes "$es_nodes")
[[ -n "$es_port" ]] && args+=(--es-port "$es_port")
[[ -n "$es_net_ssl" ]] && args+=(--es-net-ssl "$es_net_ssl")
[[ -n "$es_nodes_wan_only" ]] && args+=(--es-nodes-wan-only "$es_nodes_wan_only")
[[ -n "$es_batch_size_entries" ]] && args+=(--es-batch-size-entries "$es_batch_size_entries")
[[ -n "$es_batch_size_bytes" ]] && args+=(--es-batch-size-bytes "$es_batch_size_bytes")
[[ -n "$es_http_timeout" ]] && args+=(--es-http-timeout "$es_http_timeout")
"${SPARK_SUBMIT-spark-submit}" "${args[@]}"
