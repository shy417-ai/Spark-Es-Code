#!/usr/bin/env bash

set -euo pipefail

project_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)

usage() {
  cat <<'USAGE'
Usage: spark2es_daily.sh [writer options] [spark-submit options]

Defaults: SPARK_SUBMIT=spark-submit, APP_JAR=spark-es-writer/target/spark-es-writer-1.0.0-SNAPSHOT-shaded.jar,
--rule-table=module_index_rule, --dry-run=false, --partitions=12,
--batch-entries=1000, --error-index=doc_meta_write_error,
--max-error-count=10000, --max-error-rate=0.001.
Provide --source-table and --es-nodes or set SOURCE_TABLE and ES_NODES.

Writer options: --source-table, --rule-table, --where, --batch-id, --job-id, --dry-run,
--partitions, --error-index, --max-error-count, --max-error-rate,
--es-nodes, --es-port, --es-net-ssl, --es-nodes-wan-only (true), --batch-entries,
--es-batch-size-bytes, --es-http-timeout.
Compatibility aliases: --write-partitions, --es-batch-size-entries, --error-count-threshold, --error-ratio-threshold.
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
app_jar=${APP_JAR-$project_root/spark-es-writer/target/spark-es-writer-1.0.0-SNAPSHOT-shaded.jar}
main_class=${MAIN_CLASS-com.example.es.Spark2Es}

writer_args=()
spark_conf=()
seen='|'
while (($#)); do
  if [[ "$1" == --help || "$1" == -h ]]; then usage; exit 0; fi
  option=${1//_/-}
  case "$option" in
    --write-partitions) option=--partitions ;;
    --es-batch-size-entries) option=--batch-entries ;;
    --error-count-threshold) option=--max-error-count ;;
    --error-ratio-threshold) option=--max-error-rate ;;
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
    --es-net-ssl) spark_conf+=(--conf "spark.es.net.ssl=$2") ;;
    --es-batch-size-bytes) spark_conf+=(--conf "spark.es.batch.size.bytes=$2") ;;
    --es-http-timeout) spark_conf+=(--conf "spark.es.http.timeout=$2") ;;
    --es-nodes-wan-only)
      [[ "$2" == true ]] || { printf '%s\n' 'The cloud Spark2Es version requires WAN mode.' >&2; exit 2; }
      ;;
    --source-table|--rule-table|--where|--batch-id|--job-id|--dry-run|--partitions|--error-index|--max-error-count|--max-error-rate|--es-nodes|--es-port|--batch-entries)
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
if [[ "$seen" != *"|--source-table|"* && -z ${SOURCE_TABLE-} ]]; then
  printf '%s\n' 'Provide --source-table or SOURCE_TABLE.' >&2
  exit 2
fi
if [[ "$seen" != *"|--es-nodes|"* && -z ${ES_NODES-} ]]; then
  printf '%s\n' 'Provide --es-nodes or ES_NODES.' >&2
  exit 2
fi
if [[ "$seen" != *"|--es-nodes-wan-only|"* && "${ES_NODES_WAN_ONLY-true}" != true ]]; then
  printf '%s\n' 'The cloud Spark2Es version requires WAN mode.' >&2
  exit 2
fi

append_default --source-table "${SOURCE_TABLE-}"
append_default --rule-table "${RULE_TABLE-module_index_rule}"
append_default --where "${WHERE-${SOURCE_WHERE-}}"
append_default --batch-id "${BATCH_ID-}"
append_default --job-id "${JOB_ID-}"
append_default --dry-run "${DRY_RUN-false}"
append_default --partitions "${PARTITIONS-${WRITE_PARTITIONS-12}}"
append_default --error-index "${ERROR_INDEX-doc_meta_write_error}"
append_default --max-error-count "${MAX_ERROR_COUNT-${ERROR_COUNT_THRESHOLD-10000}}"
append_default --max-error-rate "${MAX_ERROR_RATE-${ERROR_RATIO_THRESHOLD-0.001}}"
append_default --es-nodes "${ES_NODES-}"
append_default --es-port "${ES_PORT-}"
append_default --batch-entries "${BATCH_ENTRIES-${ES_BATCH_SIZE_ENTRIES-1000}}"

append_connector_default() {
  local option=$1 key=$2 value=$3
  if [[ "$seen" != *"|$option|"* && -n "$value" ]]; then
    spark_conf+=(--conf "$key=$value")
  fi
}
append_connector_default --es-net-ssl spark.es.net.ssl "${ES_NET_SSL-}"
append_connector_default --es-batch-size-bytes spark.es.batch.size.bytes "${ES_BATCH_SIZE_BYTES-}"
append_connector_default --es-http-timeout spark.es.http.timeout "${ES_HTTP_TIMEOUT-}"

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
