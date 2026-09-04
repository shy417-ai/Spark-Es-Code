# Task 7 Report: Spark Submit Wrappers and Sequential Backfill Retry

## Implementation

- Added `bin/module_index_planner.sh` for `com.example.sparkes.planner.ModuleIndexPlanner` using its exact public planner flags.
- Added `bin/spark2es_daily.sh` for `com.example.sparkes.writer.Spark2Es` using its exact public writer and Elasticsearch option flags.
- Added `bin/es_full_backfill.sh`, which runs batches `0..127` sequentially (or one requested `--batch-id`), completes the first pass after failures, retries failed IDs once, writes separate attempt logs, and returns the IDs that still failed.
- All wrappers use Bash argument arrays and quoted expansion, reject unknown and duplicate flags, validate numeric inputs, use CLI > environment > default precedence, document defaults in `--help`, and avoid `eval`.
- Added the requested executable fake-submit test harness at `src/test/bash/es_full_backfill_test.sh`.

## TDD Evidence

The test was added before production scripts. Its first run was red as required:

```text
src/test/bash/es_full_backfill_test.sh: line 53: /Users/shenhuayu/Documents/ChatGPT/Devproj/bin/es_full_backfill.sh: No such file or directory
```

The fake submitter records received arguments and can fail listed batches. The final test covers full-range order, a single requested batch, first-pass continuation and retry order, persistent failure reporting, and CLI-over-environment precedence.

## Verification

Executed without Maven or network access:

```text
bash -n bin/module_index_planner.sh
bash -n bin/spark2es_daily.sh
bash -n bin/es_full_backfill.sh
bash -n src/test/bash/es_full_backfill_test.sh
bash src/test/bash/es_full_backfill_test.sh
```

Output from the final fake-submit test:

```text
Failed batch IDs: 2 9
es_full_backfill_test: PASS
```

The displayed failed IDs are the intentional persistent-failure scenario. Additional wrapper-contract checks verified that the daily runner forwards `--batch-id 35` and `--source-table cli.source`, and rejects an unknown backfill option and batch ID `128`. `git diff --check` completed successfully.

## Self-review

- `es_full_backfill.sh` captures the submit exit code after `tee` from `PIPESTATUS[0]`, so logging cannot conceal a Spark failure.
- The retry pass iterates only IDs accumulated by the completed first pass.
- Each attempt uses `batch-<id>-attempt-<n>.log`; the log directory is created with `mkdir -p` and checked as a directory.
- No shell `eval` is used; every external command receives a quoted array expansion.

## Concerns

- This task intentionally defers Maven compilation and real Spark/Elasticsearch execution. Operators must supply a Spark-compatible shaded JAR through `APP_JAR` (default: `target/spark-es-toolkit-1.0.0-SNAPSHOT-shaded.jar`) and their platform's `SPARK_SUBMIT`.

## Commit

- `feat: add planner daily and backfill runners`

## Fix Round 1: Backfill Help Defaults

`es_full_backfill.sh --help` now displays the wrapper's `LOG_DIR`,
`SPARK_SUBMIT`, and `APP_JAR` defaults together with every delegated writer
default. The fake-submit harness first verified the missing value as RED:

```text
FAIL: backfill help should show delegated default SPARK_SUBMIT=spark-submit
```

Fresh verification completed without Maven or network access:

```text
bash -n bin/module_index_planner.sh
bash -n bin/spark2es_daily.sh
bash -n bin/es_full_backfill.sh
bash -n src/test/bash/es_full_backfill_test.sh
bash src/test/bash/es_full_backfill_test.sh
```

Output:

```text
Failed batch IDs: 2 9
es_full_backfill_test: PASS
```
