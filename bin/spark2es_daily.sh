#!/usr/bin/env bash

set -euo pipefail

usage() {
  cat <<'USAGE'
Usage: spark2es_daily.sh [writer options] [spark-submit options]

Defaults: SPARK_SUBMIT=spark-submit, APP_JAR=target/spark-es-toolkit-1.0.0-SNAPSHOT-shaded.jar,
--source-table=default.source_table, --rule-table=default.module_index_rule,
--dry-run=false, --write-partitions=1, --error-index=module_index_error,
--error-count-threshold=0, --error-ratio-threshold=0.0.

Writer options: --source-table, --rule-table, --where, --batch-id, --job-id, --dry-run,
--write-partitions, --error-index, --error-count-threshold, --error-ratio-threshold,
--es-nodes, --es-port, --es-net-ssl, --es-nodes-wan-only, --es-batch-size-entries,
--es-batch-size-bytes, --es-http-timeout.
Compatibility aliases: --partitions, --batch-entries, --max-error-count, --max-error-rate.
Options may use underscores in place of hyphens.

Spark options: --master, --deploy-mode, --queue, --driver-cores, --driver-memory,
--executor-instances, --executor-cores, --executor-memory, --connector-jar,
--app-jar, --main-class, --conf (repeatable).
USAGE
}

master=${SPARK_MASTER-}
deploy_mode=${DEPLOY_MODE-}
queue=${SPARK_QUEUE-}
driver_cores=${DRIVER_CORES-}
driver_memory=${DRIVER_MEMORY-}
executor_instances=${EXECUTOR_INSTANCES-}
executor_cores=${EXECUTOR_CORES-}
executor_memory=${EXECUTOR_MEMORY-}
connector_jar=${ES_CONNECTOR_JAR-}
app_jar=${APP_JAR-target/spark-es-toolkit-1.0.0-SNAPSHOT-shaded.jar}
main_class=${MAIN_CLASS-com.example.sparkes.writer.Spark2Es}

writer_args=()
spark_conf=()
seen='|'
while (($#)); do
  if [[ "$1" == --help || "$1" == -h ]]; then usage; exit 0; fi
  option=${1//_/-}
  case "$option" in
    --partitions) option=--write-partitions ;;
    --batch-entries) option=--es-batch-size-entries ;;
    --max-error-count) option=--error-count-threshold ;;
    --max-error-rate) option=--error-ratio-threshold ;;
    --jars) option=--connector-jar ;;
  esac
  (($# >= 2)) && [[ "$2" != --* ]] || { printf 'Missing value for %s\n' "$option" >&2; exit 2; }
  if [[ "$option" != --conf ]]; then
    case "$seen" in *"|$option|"*) printf 'Duplicate option: %s\n' "$option" >&2; exit 2;; esac
    seen+="$option|"
  fi
  case "$option" in
    --master) master=$2 ;;
    --deploy-mode) deploy_mode=$2 ;;
    --queue) queue=$2 ;;
    --driver-cores) driver_cores=$2 ;;
    --driver-memory) driver_memory=$2 ;;
    --executor-instances) executor_instances=$2 ;;
    --executor-cores) executor_cores=$2 ;;
    --executor-memory) executor_memory=$2 ;;
    --connector-jar) connector_jar=$2 ;;
    --app-jar) app_jar=$2 ;;
    --main-class) main_class=$2 ;;
    --conf) spark_conf+=(--conf "$2") ;;
    --source-table|--rule-table|--where|--batch-id|--job-id|--dry-run|--write-partitions|--error-index|--error-count-threshold|--error-ratio-threshold|--es-nodes|--es-port|--es-net-ssl|--es-nodes-wan-only|--es-batch-size-entries|--es-batch-size-bytes|--es-http-timeout)
      writer_args+=("$option" "$2") ;;
    *) printf 'Unknown option: %s\n' "$option" >&2; exit 2 ;;
  esac
  shift 2
done

# Pass environment settings as application arguments for YARN cluster mode.
append_default() {
  local option=$1 value=$2
  if [[ "$seen" != *"|$option|"* && -n "$value" ]]; then
    writer_args+=("$option" "$value")
  fi
}
append_default --source-table "${SOURCE_TABLE-default.source_table}"
append_default --rule-table "${RULE_TABLE-default.module_index_rule}"
append_default --where "${WHERE-${SOURCE_WHERE-}}"
append_default --batch-id "${BATCH_ID-}"
append_default --job-id "${JOB_ID-}"
append_default --dry-run "${DRY_RUN-false}"
append_default --write-partitions "${WRITE_PARTITIONS-${PARTITIONS-1}}"
append_default --error-index "${ERROR_INDEX-module_index_error}"
append_default --error-count-threshold "${ERROR_COUNT_THRESHOLD-${MAX_ERROR_COUNT-0}}"
append_default --error-ratio-threshold "${ERROR_RATIO_THRESHOLD-${MAX_ERROR_RATE-0.0}}"
append_default --es-nodes "${ES_NODES-}"
append_default --es-port "${ES_PORT-}"
append_default --es-net-ssl "${ES_NET_SSL-}"
append_default --es-nodes-wan-only "${ES_NODES_WAN_ONLY-}"
append_default --es-batch-size-entries "${ES_BATCH_SIZE_ENTRIES-${BATCH_ENTRIES-}}"
append_default --es-batch-size-bytes "${ES_BATCH_SIZE_BYTES-}"
append_default --es-http-timeout "${ES_HTTP_TIMEOUT-}"

submit_args=(--class "$main_class")
[[ -n "$master" ]] && submit_args+=(--master "$master")
[[ -n "$deploy_mode" ]] && submit_args+=(--deploy-mode "$deploy_mode")
[[ -n "$queue" ]] && submit_args+=(--queue "$queue")
[[ -n "$driver_cores" ]] && submit_args+=(--driver-cores "$driver_cores")
[[ -n "$driver_memory" ]] && submit_args+=(--driver-memory "$driver_memory")
[[ -n "$executor_instances" ]] && submit_args+=(--num-executors "$executor_instances")
[[ -n "$executor_cores" ]] && submit_args+=(--executor-cores "$executor_cores")
[[ -n "$executor_memory" ]] && submit_args+=(--executor-memory "$executor_memory")
[[ -n "$connector_jar" ]] && submit_args+=(--jars "$connector_jar")

exec "${SPARK_SUBMIT-${SPARK_SUBMIT_BIN-spark-submit}}" "${submit_args[@]}" ${spark_conf[@]+"${spark_conf[@]}"} \
  "$app_jar" ${writer_args[@]+"${writer_args[@]}"}
