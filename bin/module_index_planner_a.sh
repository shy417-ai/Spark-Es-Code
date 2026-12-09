#!/usr/bin/env bash
set -euo pipefail

project_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)

if [[ "${1-}" == --help ]]; then
  cat <<'HELP'
Usage: module_index_planner_a.sh --action draft|publish|status [options]
Options: --database, --version, --source-table, --where.
Install planner-a/sql/module_index_rule.sql in the selected Hive database first.
HELP
  exit 0
fi

exec "${SPARK_SUBMIT-spark-submit}" --class com.example.sparkes.planner.a.ModuleIndexPlannerA \
  "${APP_JAR-$project_root/planner-a/target/planner-a-1.0.0-SNAPSHOT-shaded.jar}" "$@"
