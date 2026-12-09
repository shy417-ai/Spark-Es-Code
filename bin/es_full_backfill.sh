#!/usr/bin/env bash

set -uo pipefail

SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)

# ========================= 默认配置 =========================
# 参数优先级：命令行参数 > 环境变量 > 下列默认值。

SPARK_SUBMIT_BIN=${SPARK_SUBMIT_BIN:-${SPARK_SUBMIT:-spark-submit}}
SPARK_MASTER=${SPARK_MASTER:-yarn}
DEPLOY_MODE=${DEPLOY_MODE:-cluster}
SPARK_QUEUE=${SPARK_QUEUE:-default}

APP_JAR=${APP_JAR:-$SCRIPT_DIR/../spark-es-writer/target/spark-es-writer-1.0.0-SNAPSHOT-shaded.jar}
ES_CONNECTOR_JAR=${ES_CONNECTOR_JAR:-}
MAIN_CLASS=${MAIN_CLASS:-com.example.es.Spark2Es}

SOURCE_TABLE=${SOURCE_TABLE:-ods.non_structured_metadata}
RULE_TABLE=${RULE_TABLE:-module_index_rule}
SOURCE_WHERE=${SOURCE_WHERE:-}

ES_NODES=${ES_NODES:-es.example.com}
ES_PORT=${ES_PORT:-9200}

DRIVER_CORES=${DRIVER_CORES:-1}
DRIVER_MEMORY=${DRIVER_MEMORY:-4g}
EXECUTOR_INSTANCES=${EXECUTOR_INSTANCES:-8}
EXECUTOR_CORES=${EXECUTOR_CORES:-4}
EXECUTOR_MEMORY=${EXECUTOR_MEMORY:-8g}

PARTITIONS=${PARTITIONS:-${WRITE_PARTITIONS:-12}}
BATCH_ENTRIES=${BATCH_ENTRIES:-${ES_BATCH_SIZE_ENTRIES:-1000}}
ERROR_INDEX=${ERROR_INDEX:-doc_meta_write_error}
MAX_ERROR_COUNT=${MAX_ERROR_COUNT:-${ERROR_COUNT_THRESHOLD:-10000}}
MAX_ERROR_RATE=${MAX_ERROR_RATE:-${ERROR_RATIO_THRESHOLD:-0.001}}
DRY_RUN=${DRY_RUN:-false}

BATCH_ID=${BATCH_ID:-}
RUN_ID=${RUN_ID:-es_backfill_$(date '+%Y%m%d_%H%M%S')}
LOG_ROOT=${LOG_ROOT:-${LOG_DIR:-./logs}}

EXTRA_SPARK_CONF_VALUES=()
[[ -n "${ES_NET_SSL-}" ]] && EXTRA_SPARK_CONF_VALUES+=("spark.es.net.ssl=$ES_NET_SSL")
[[ -n "${ES_BATCH_SIZE_BYTES-}" ]] && EXTRA_SPARK_CONF_VALUES+=("spark.es.batch.size.bytes=$ES_BATCH_SIZE_BYTES")
[[ -n "${ES_HTTP_TIMEOUT-}" ]] && EXTRA_SPARK_CONF_VALUES+=("spark.es.http.timeout=$ES_HTTP_TIMEOUT")
WAN_ONLY=${ES_NODES_WAN_ONLY:-true}

# ========================= 命令行参数 =========================

usage() {
  cat <<'USAGE'
用法：
  es_full_backfill.sh [options]

批次：
  不传 --batch-id               顺序执行 0～127，最后补跑首轮失败批次
  --batch-id 7                 只执行第 7 批，失败后再补跑一次

数据参数：
  --source-table TABLE         默认：ods.non_structured_metadata
  --rule-table TABLE           默认：module_index_rule
  --where CONDITION            默认：空，不追加过滤条件

Spark 参数：
  --master MASTER              默认：yarn
  --deploy-mode MODE           默认：cluster
  --queue QUEUE                默认：default
  --driver-cores N             默认：1
  --driver-memory SIZE         默认：4g
  --executor-instances N       默认：8
  --executor-cores N           默认：4
  --executor-memory SIZE       默认：8g
  --conf KEY=VALUE             可重复传入

程序及 ES 参数：
  --app-jar PATH
  --connector-jar PATH          集群未提供 Connector 时指定
  --main-class CLASS
  --es-nodes HOSTS
  --es-port PORT
  --partitions N
  --batch-entries N
  --error-index INDEX
  --max-error-count N
  --max-error-rate RATE
  --dry-run true|false
  --run-id ID
  --log-root PATH

所有参数也可通过对应的大写环境变量传入；命令行参数优先。
USAGE
}

require_value() {
  local option=$1
  local count=$2
  if ((count < 2)); then
    printf '参数 %s 缺少值\n' "$option" >&2
    exit 2
  fi
}

while (($# > 0)); do
  case "$1" in
    --source-table|--source_table)
      require_value "$1" "$#"; SOURCE_TABLE=$2; shift 2 ;;
    --rule-table|--rule_table)
      require_value "$1" "$#"; RULE_TABLE=$2; shift 2 ;;
    --where)
      require_value "$1" "$#"; SOURCE_WHERE=$2; shift 2 ;;
    --master)
      require_value "$1" "$#"; SPARK_MASTER=$2; shift 2 ;;
    --deploy-mode|--deploy_mode)
      require_value "$1" "$#"; DEPLOY_MODE=$2; shift 2 ;;
    --queue)
      require_value "$1" "$#"; SPARK_QUEUE=$2; shift 2 ;;
    --driver-cores|--driver_cores)
      require_value "$1" "$#"; DRIVER_CORES=$2; shift 2 ;;
    --driver-memory|--driver_memory)
      require_value "$1" "$#"; DRIVER_MEMORY=$2; shift 2 ;;
    --executor-instances|--executor_instances)
      require_value "$1" "$#"; EXECUTOR_INSTANCES=$2; shift 2 ;;
    --executor-cores|--executor_cores)
      require_value "$1" "$#"; EXECUTOR_CORES=$2; shift 2 ;;
    --executor-memory|--executor_memory)
      require_value "$1" "$#"; EXECUTOR_MEMORY=$2; shift 2 ;;
    --conf)
      require_value "$1" "$#"; EXTRA_SPARK_CONF_VALUES+=("$2"); shift 2 ;;
    --app-jar|--app_jar)
      require_value "$1" "$#"; APP_JAR=$2; shift 2 ;;
    --connector-jar|--connector_jar)
      require_value "$1" "$#"; ES_CONNECTOR_JAR=$2; shift 2 ;;
    --main-class|--main_class)
      require_value "$1" "$#"; MAIN_CLASS=$2; shift 2 ;;
    --es-nodes|--es_nodes)
      require_value "$1" "$#"; ES_NODES=$2; shift 2 ;;
    --es-net-ssl|--es_net_ssl)
      require_value "$1" "$#"; EXTRA_SPARK_CONF_VALUES+=("spark.es.net.ssl=$2"); shift 2 ;;
    --es-batch-size-bytes|--es_batch_size_bytes)
      require_value "$1" "$#"; EXTRA_SPARK_CONF_VALUES+=("spark.es.batch.size.bytes=$2"); shift 2 ;;
    --es-http-timeout|--es_http_timeout)
      require_value "$1" "$#"; EXTRA_SPARK_CONF_VALUES+=("spark.es.http.timeout=$2"); shift 2 ;;
    --es-nodes-wan-only|--es_nodes_wan_only)
      require_value "$1" "$#"; WAN_ONLY=$2; shift 2 ;;
    --es-port|--es_port)
      require_value "$1" "$#"; ES_PORT=$2; shift 2 ;;
    --partitions|--write-partitions)
      require_value "$1" "$#"; PARTITIONS=$2; shift 2 ;;
    --batch-entries|--batch_entries|--es-batch-size-entries)
      require_value "$1" "$#"; BATCH_ENTRIES=$2; shift 2 ;;
    --error-index|--error_index)
      require_value "$1" "$#"; ERROR_INDEX=$2; shift 2 ;;
    --max-error-count|--max_error_count|--error-count-threshold)
      require_value "$1" "$#"; MAX_ERROR_COUNT=$2; shift 2 ;;
    --max-error-rate|--max_error_rate|--error-ratio-threshold)
      require_value "$1" "$#"; MAX_ERROR_RATE=$2; shift 2 ;;
    --dry-run|--dry_run)
      require_value "$1" "$#"; DRY_RUN=$2; shift 2 ;;
    --batch-id|--batch_id)
      require_value "$1" "$#"; BATCH_ID=$2; shift 2 ;;
    --run-id|--run_id)
      require_value "$1" "$#"; RUN_ID=$2; shift 2 ;;
    --log-root|--log_root)
      require_value "$1" "$#"; LOG_ROOT=$2; shift 2 ;;
    --help|-h)
      usage; exit 0 ;;
    *)
      printf '未知参数：%s\n' "$1" >&2
      usage >&2
      exit 2 ;;
  esac
done

# ========================= 参数校验 =========================

if [[ "$WAN_ONLY" != true ]]; then
  printf '%s\n' 'The cloud Spark2Es version requires WAN mode.' >&2
  exit 2
fi

if [[ -n "$BATCH_ID" ]] &&
   { [[ ! "$BATCH_ID" =~ ^[0-9]{1,3}$ ]] || ((10#$BATCH_ID > 127)); }; then
  printf 'batch-id 必须在 0～127 之间，当前值：%s\n' "$BATCH_ID" >&2
  exit 2
fi

if [[ ! -f "$APP_JAR" ]]; then
  printf 'APP_JAR 不存在：%s\n' "$APP_JAR" >&2
  exit 2
fi

if [[ -n "$ES_CONNECTOR_JAR" && "$ES_CONNECTOR_JAR" != *://* && ! -f "$ES_CONNECTOR_JAR" ]]; then
  printf 'ES_CONNECTOR_JAR 不存在：%s\n' "$ES_CONNECTOR_JAR" >&2
  exit 2
fi

if [[ -n "$BATCH_ID" ]]; then
  BATCH_START=$((10#$BATCH_ID))
  BATCH_END=$BATCH_START
  RUN_MODE=single
else
  BATCH_START=0
  BATCH_END=127
  RUN_MODE=full
fi

RUN_LOG_DIR="$LOG_ROOT/$RUN_ID"
SUMMARY_LOG="$RUN_LOG_DIR/summary.log"
ALL_BATCH_LOG="$RUN_LOG_DIR/all_batches.log"
INITIAL_FAILED_FILE="$RUN_LOG_DIR/failed_initial.txt"
FINAL_FAILED_FILE="$RUN_LOG_DIR/failed_final.txt"

mkdir -p "$RUN_LOG_DIR"
: > "$SUMMARY_LOG"
: > "$ALL_BATCH_LOG"
: > "$INITIAL_FAILED_FILE"
: > "$FINAL_FAILED_FILE"

# ========================= 日志函数 =========================

timestamp() {
  date '+%Y-%m-%d %H:%M:%S'
}

summary_log() {
  printf '[%s] %s\n' "$(timestamp)" "$*" | tee -a "$SUMMARY_LOG"
}

batch_log() {
  local log_file=$1
  shift
  printf '[%s] %s\n' "$(timestamp)" "$*" |
    tee -a "$log_file" "$ALL_BATCH_LOG" "$SUMMARY_LOG"
}

# ========================= 单批执行 =========================

run_batch() {
  local batch_id=$1
  local phase=$2
  local batch_name
  local hash_start
  local hash_end
  local batch_log_file
  local started_at
  local finished_at
  local elapsed_seconds
  local exit_code

  printf -v batch_name '%03d' "$batch_id"
  printf -v hash_start '%04x' "$((batch_id * 0x0200))"
  printf -v hash_end '%04x' "$((batch_id * 0x0200 + 0x01ff))"
  batch_log_file="$RUN_LOG_DIR/batch_${batch_name}_${phase}.log"
  started_at=$(date +%s)

  local spark_command=(
    "$SPARK_SUBMIT_BIN"
    --master "$SPARK_MASTER"
    --deploy-mode "$DEPLOY_MODE"
    --driver-cores "$DRIVER_CORES"
    --driver-memory "$DRIVER_MEMORY"
    --num-executors "$EXECUTOR_INSTANCES"
    --executor-cores "$EXECUTOR_CORES"
    --executor-memory "$EXECUTOR_MEMORY"
  )

  if [[ -n "$SPARK_QUEUE" ]]; then
    spark_command+=(--queue "$SPARK_QUEUE")
  fi

  local spark_conf
  for spark_conf in ${EXTRA_SPARK_CONF_VALUES[@]+"${EXTRA_SPARK_CONF_VALUES[@]}"}; do
    spark_command+=(--conf "$spark_conf")
  done

  if [[ "$SPARK_MASTER" == "yarn" ]]; then
    spark_command+=(--conf spark.yarn.submit.waitAppCompletion=true)
  fi
  if [[ -n "$ES_CONNECTOR_JAR" ]]; then
    spark_command+=(--jars "$ES_CONNECTOR_JAR")
  fi

  spark_command+=(
    --class "$MAIN_CLASS"
    "$APP_JAR"
    --source-table "$SOURCE_TABLE"
    --rule-table "$RULE_TABLE"
    --es-nodes "$ES_NODES"
    --es-port "$ES_PORT"
    --partitions "$PARTITIONS"
    --batch-entries "$BATCH_ENTRIES"
    --error-index "$ERROR_INDEX"
    --max-error-count "$MAX_ERROR_COUNT"
    --max-error-rate "$MAX_ERROR_RATE"
    --batch-id "$batch_id"
    --job-id "${RUN_ID}_batch_${batch_name}_${phase}"
    --dry-run "$DRY_RUN"
  )

  if [[ -n "$SOURCE_WHERE" ]]; then
    spark_command+=(--where "$SOURCE_WHERE")
  fi

  : > "$batch_log_file"
  batch_log "$batch_log_file" \
    "BATCH_START phase=$phase batch_id=$batch_id hash_range=$hash_start-$hash_end log=$batch_log_file"

  printf '[%s] SUBMIT %q --class %q\n' "$(timestamp)" "$SPARK_SUBMIT_BIN" "$MAIN_CLASS" |
    tee -a "$batch_log_file" "$ALL_BATCH_LOG"

  "${spark_command[@]}" 2>&1 | tee -a "$batch_log_file" "$ALL_BATCH_LOG"
  exit_code=${PIPESTATUS[0]}

  finished_at=$(date +%s)
  elapsed_seconds=$((finished_at - started_at))

  if ((exit_code == 0)); then
    batch_log "$batch_log_file" \
      "BATCH_SUCCESS phase=$phase batch_id=$batch_id hash_range=$hash_start-$hash_end elapsed_seconds=$elapsed_seconds"
  else
    batch_log "$batch_log_file" \
      "BATCH_FAILED phase=$phase batch_id=$batch_id hash_range=$hash_start-$hash_end exit_code=$exit_code elapsed_seconds=$elapsed_seconds"
  fi

  return "$exit_code"
}

# ========================= 第一轮铺底 =========================

summary_log \
  "RUN_START run_id=$RUN_ID run_mode=$RUN_MODE batch_range=$BATCH_START-$BATCH_END source_table=$SOURCE_TABLE rule_table=$RULE_TABLE where=${SOURCE_WHERE:-<none>}"
summary_log \
  "SPARK_CONFIG master=$SPARK_MASTER deploy_mode=$DEPLOY_MODE queue=$SPARK_QUEUE executors=$EXECUTOR_INSTANCES executor_cores=$EXECUTOR_CORES executor_memory=$EXECUTOR_MEMORY"

initial_failed_batches=()

for ((batch_id=BATCH_START; batch_id<=BATCH_END; batch_id++)); do
  if run_batch "$batch_id" initial; then
    :
  else
    initial_failed_batches+=("$batch_id")
    printf '%s\n' "$batch_id" >> "$INITIAL_FAILED_FILE"
    summary_log "MARK_FAILED batch_id=$batch_id; continue_with_next_batch=true"
  fi
done

summary_log \
  "INITIAL_FINISHED total=$((BATCH_END - BATCH_START + 1)) failed=${#initial_failed_batches[@]}"

# ========================= 失败批次补写 =========================

final_failed_batches=()

if ((${#initial_failed_batches[@]} > 0)); then
  summary_log "RETRY_START batches=${initial_failed_batches[*]}"

  for batch_id in "${initial_failed_batches[@]}"; do
    if run_batch "$batch_id" retry; then
      summary_log "RETRY_RECOVERED batch_id=$batch_id"
    else
      final_failed_batches+=("$batch_id")
      printf '%s\n' "$batch_id" >> "$FINAL_FAILED_FILE"
      summary_log "RETRY_STILL_FAILED batch_id=$batch_id"
    fi
  done
else
  summary_log "RETRY_SKIPPED reason=no_initial_failure"
fi

# ========================= 最终结果 =========================

if ((${#final_failed_batches[@]} > 0)); then
  summary_log \
    "FINAL_STATUS=FAILED remaining_batches=${final_failed_batches[*]} failed_file=$FINAL_FAILED_FILE"
  exit 1
fi

summary_log \
  "FINAL_STATUS=SUCCESS recovered_batches=${initial_failed_batches[*]:-none} log_dir=$RUN_LOG_DIR"
exit 0
