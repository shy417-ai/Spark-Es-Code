#!/usr/bin/env bash
set -euo pipefail

if [[ "${1-}" == --help ]]; then
  cat <<'HELP'
Usage: module_index_planner_a.sh --action draft|publish|status [options]
Options: --database, --version, --source-table, --where.
Install sql/planner/a/module_index_rule.sql in the selected Hive database first.
HELP
  exit 0
fi

exec "${SPARK_SUBMIT-spark-submit}" --class com.example.sparkes.planner.a.ModuleIndexPlannerA \
  "${APP_JAR-target/spark-es-toolkit-1.0.0-SNAPSHOT-shaded.jar}" "$@"
