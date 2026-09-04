#!/usr/bin/env bash

set -euo pipefail

project_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
script="$project_root/bin/es_full_backfill.sh"
temp_dir=$(mktemp -d)
trap 'rm -rf "$temp_dir"' EXIT

fake_submit="$temp_dir/fake-spark-submit"
invocations="$temp_dir/invocations.log"
arguments_log="$temp_dir/arguments.log"
attempts="$temp_dir/attempts"

cat > "$fake_submit" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail

printf '%q ' "$@" >> "$FAKE_SUBMIT_ARGUMENTS"
printf '\n' >> "$FAKE_SUBMIT_ARGUMENTS"

batch_id=""
while (($#)); do
  if [[ "$1" == "--batch-id" ]]; then
    batch_id="$2"
    shift 2
  else
    shift
  fi
done

printf '%s\n' "$batch_id" >> "$FAKE_SUBMIT_LOG"
attempt_file="$FAKE_SUBMIT_ATTEMPTS/$batch_id"
attempt=0
[[ -f "$attempt_file" ]] && attempt=$(<"$attempt_file")
printf '%s' "$((attempt + 1))" > "$attempt_file"

case ",${FAIL_BATCHES:-}," in
  *",$batch_id,"*) exit 1 ;;
esac
EOF
chmod +x "$fake_submit"

fail() {
  printf 'FAIL: %s\n' "$*" >&2
  exit 1
}

assert_equals() {
  local expected=$1 actual=$2 message=$3
  [[ "$actual" == "$expected" ]] || fail "$message (expected '$expected', got '$actual')"
}

run_backfill() {
  : > "$invocations"
  : > "$arguments_log"
  rm -f "$attempts"/*
  FAKE_SUBMIT_LOG="$invocations" \
    FAKE_SUBMIT_ARGUMENTS="$arguments_log" \
    FAKE_SUBMIT_ATTEMPTS="$attempts" \
    SPARK_SUBMIT="$fake_submit" \
    APP_JAR="$temp_dir/app.jar" \
    LOG_DIR="$temp_dir/logs" \
    "$script" "$@"
}

mkdir -p "$attempts"
: > "$temp_dir/app.jar"

help_output=$("$script" --help)
for default in \
  'LOG_DIR=logs/es_backfill' \
  'SPARK_SUBMIT=spark-submit' \
  'APP_JAR=target/spark-es-toolkit-1.0.0-SNAPSHOT-shaded.jar' \
  '--source-table=default.source_table' \
  '--rule-table=default.module_index_rule' \
  '--dry-run=false' \
  '--write-partitions=1' \
  '--error-index=module_index_error' \
  '--error-count-threshold=0' \
  '--error-ratio-threshold=0.0'; do
  [[ "$help_output" == *"$default"* ]] || fail "backfill help should show delegated default $default"
done

run_backfill
expected_all=$(seq 0 127)
assert_equals "$expected_all" "$(cat "$invocations")" "full backfill should submit batches 0 through 127 once"

run_backfill --batch-id 35
assert_equals "35" "$(cat "$invocations")" "one requested batch should submit exactly once"

set +e
FAIL_BATCHES="2,9" run_backfill
status=$?
set -e
[[ $status -ne 0 ]] || fail "persistent failures should make the full backfill fail after retry"
ids=$(cat "$invocations")
assert_equals "3" "$(printf '%s\n' "$ids" | sed -n '4p')" "first pass should continue after a failure"
assert_equals "2" "$(printf '%s\n' "$ids" | sed -n '129p')" "batch 2 should retry after the first pass"
assert_equals "9" "$(printf '%s\n' "$ids" | sed -n '130p')" "batch 9 should retry after the first pass"

set +e
output=$(FAIL_BATCHES="5" run_backfill 2>&1)
status=$?
set -e
[[ $status -ne 0 ]] || fail "a batch that fails both attempts should make backfill fail"
[[ "$output" == *"Failed batch IDs: 5"* ]] || fail "final output should name failed batch IDs"

SOURCE_TABLE="env.source" run_backfill --batch-id 7 --source-table cli.source
grep -F -- '--source-table cli.source' "$arguments_log" >/dev/null || { cat "$arguments_log" >&2; fail "CLI source table should override environment"; }

printf 'es_full_backfill_test: PASS\n'
