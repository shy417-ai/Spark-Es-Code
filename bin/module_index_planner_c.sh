#!/usr/bin/env bash
set -euo pipefail

if [[ "${1-}" == --help ]]; then
  printf '%s\n' 'Usage: module_index_planner_c.sh full|daily DATABASE.SOURCE_TABLE'
  printf '%s\n' 'Uses SPARK_SQL (default spark-sql) and PLANNER_C_DATABASE (default spark_es_c).'
  exit 0
fi

if [[ $# != 2 || ! "$2" =~ ^[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*$ ]]; then
  printf '%s\n' 'Usage: module_index_planner_c.sh full|daily DATABASE.SOURCE_TABLE' >&2
  exit 2
fi
case "$1" in
  full) sql_file=module_index_planner_C.sql ;;
  daily) sql_file=module_index_planner_C_daily.sql ;;
  *) printf '%s\n' 'The Plan C mode must be full or daily.' >&2; exit 2 ;;
esac

database=${PLANNER_C_DATABASE-spark_es_c}
[[ "$database" =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]] ||
  { printf '%s\n' 'Invalid Plan C database name.' >&2; exit 2; }

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
exec "${SPARK_SQL-spark-sql}" --database "$database" \
  --hiveconf "source_table=$2" -f "$root/planner-c/sql/$sql_file"
