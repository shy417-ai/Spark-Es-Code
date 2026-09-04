# Spark–Elasticsearch Toolkit

This Maven/Scala toolkit plans stable module-to-index routing rules, then writes Spark rows directly to Elasticsearch 7.17 physical indexes. It contains two separate Spark entry points:

- `com.example.sparkes.planner.ModuleIndexPlanner` creates or updates `module_index_rule`.
- `com.example.sparkes.writer.Spark2Es` reads that rule snapshot and writes the source rows.

The planner does not create Elasticsearch indexes; the writer does not modify routing rules. Provision templates, indexes, aliases, and migrations deliberately on the cluster side.

## Build and layout

Build the shaded job artifact (Spark and Elasticsearch connector dependencies are provided by the runtime):

```bash
mvn package
```

The launch scripts default to `target/spark-es-toolkit-1.0.0-SNAPSHOT-shaded.jar`. Create the rule table once with `sql/module_index_rule.sql`. ES 7.17 request examples are in `sql/elasticsearch/index_templates.json` and `sql/elasticsearch/alias_examples.json`; each has a labeled Kibana Dev Tools endpoint and a separately valid JSON request body.

`conf/application-example.conf` is an inventory of non-secret Spark and connector settings; the scripts themselves accept their documented CLI options and environment variables.

## Rule state and routing

`default.module_index_rule` has one current rule per `module_id`:

| Column | Meaning |
|---|---|
| `module_id` | unique module key |
| `tier` | `HEAD`, `MID`, or `TAIL` |
| `target_index` | fixed physical index for normal rules |
| `index_prefix`, `bucket_count` | fixed hash-index family for huge Head rules; normal rules use `bucket_count=1` |
| `doc_count`, `last_batch_id` | cumulative count and idempotency marker |
| `enabled` | writer permit switch |
| `created_at`, `updated_at` | rule lifecycle timestamps |

Defaults classify fewer than 20,000,000 documents as Tail; 20,000,000 through 100,000,000 as Mid; greater counts as Head. A Head becomes bucketed only above 500,000,000, using `ceil(doc_count / 500,000,000)` buckets with a minimum of two. With the default `index-root=doc_meta`, Mid uses `doc_meta_mid_000` through `_007`, Tail uses `_000` through `_003`, a normal Head uses `doc_meta_head_<module_id>`, and a bucketed Head uses `doc_meta_head_<module_id>_<three-digit-bucket>`.

The writer broadcasts the rule snapshot, sends invalid or unmatched rows to its error stream, and writes business rows directly to physical indexes with `_id=doc_id` and Elasticsearch `index` operation semantics. It never writes through an alias. Its dynamic helper field `es_target_index` is excluded from `_source`.

## Configuration and safety

Application settings accepted as CLI flags resolve as **CLI option > upper-case environment variable (hyphens become underscores) > code default**. For example, `--source-table` overrides `SOURCE_TABLE`, which overrides `default.source_table`. This applies to planner and writer options, including the supported `--es-*` connector flags; it does not describe runner controls that have no CLI flag.

The complete planner defaults are `--mode=init`, `--planner-type=greedy`, `--source-table=default.source_table`, `--rule-table=default.module_index_rule`, `--allow-reinitialize=false`, `--tail-upper-exclusive=20000000`, `--mid-upper-inclusive=100000000`, `--huge-head-threshold-exclusive=500000000`, `--docs-per-head-bucket=500000000`, `--mid-index-count=8`, `--tail-index-count=4`, and `--index-root=doc_meta`. Writer defaults are `--source-table=default.source_table`, `--rule-table=default.module_index_rule`, `--dry-run=false`, `--write-partitions=1`, `--error-index=module_index_error`, `--error-count-threshold=0`, and `--error-ratio-threshold=0.0`.

Runner controls are environment-only: `SPARK_SUBMIT=spark-submit` and `APP_JAR=target/spark-es-toolkit-1.0.0-SNAPSHOT-shaded.jar` select the launcher and artifact for all three scripts; `LOG_DIR=logs/es_backfill` selects per-attempt log storage only for `es_full_backfill.sh`. They are not CLI flags and therefore cannot be overridden by a task option.

The writer accepts only these connector flags: `--es-nodes`, `--es-port`, `--es-net-ssl`, `--es-nodes-wan-only`, `--es-batch-size-entries`, `--es-batch-size-bytes`, and `--es-http-timeout`. Do not try to override `es.mapping.id`, `es.write.operation`, or `es.mapping.exclude`; the job fixes them for safe dynamic routing.

No credentials belong in this repository, command history, or the example config. The scripts intentionally expose no authentication-user/password flags, so an environment variable such as `ES_NET_HTTP_AUTH_PASS` is not forwarded automatically. Have the scheduler or platform-managed secret integration inject the Elasticsearch Hadoop connector's authentication configuration into the Spark submission/runtime (for example secure Hadoop/Spark configuration), and keep it out of logs. The CLI redacts names containing `password`, `secret`, or `token` when it reports malformed options.

## Planning rules

Use the production default B planner for an initial rule snapshot:

```bash
bin/module_index_planner.sh --mode init --planner-type greedy \
  --source-table warehouse.source_table \
  --rule-table warehouse.module_index_rule
```

`init` computes a complete replacement and refuses a non-empty rule table unless `--allow-reinitialize true` is given. That switch is an explicit, operator-controlled overwrite; take and validate a trusted metastore/storage snapshot first. It neither moves data in Elasticsearch nor switches aliases, so it is not a data migration or rollback mechanism.

For daily increments, use a unique business batch identifier and an incremental source or filter:

```bash
bin/module_index_planner.sh --mode daily --batch-id 2026-09-04 \
  --source-table warehouse.source_table \
  --rule-table warehouse.module_index_rule \
  --where "dt = '2026-09-04'"
```

Daily preserves every existing module's tier and physical route, only adding its observed increment to `doc_count`; new modules are planned. A repeated completely applied batch is skipped. A partly marked batch fails and requires restoration from a trusted rule-table snapshot before retrying. Do not run planner and writer concurrently: the rule table is produced, validated, then replaced with Spark overwrite semantics, which are not a cross-system transaction. If planning fails, do not start ES writing.

`greedy` (B) sorts new Mid/Tail modules by descending size and puts each on the lowest-load shared index. It is the stable production choice because it accounts for existing load. `sql` (C) is a deterministic ranked modulo assignment useful for comparison and validation, but it is an approximate balance for new modules rather than the greedy load-aware result.

Use C with the built-in SQL, or point it at a local/Hadoop filesystem URI that returns the required planner schema; the external SQL is an allocation query, not permission to write the rule table itself:

```bash
bin/module_index_planner.sh --mode init --planner-type sql \
  --planner-sql hdfs:///team/sql/module-index-planner-c.sql \
  --source-table warehouse.source_table \
  --rule-table warehouse.module_index_rule
```

## Daily writing and error policy

Run a no-write routing check first. Dry Run still reads the source and rule table and counts routes/errors, but it does not connect to Elasticsearch:

```bash
bin/spark2es_daily.sh --dry-run true \
  --source-table warehouse.source_table \
  --rule-table warehouse.module_index_rule
```

Then perform the daily write after the associated planner run has succeeded:

```bash
bin/spark2es_daily.sh --dry-run false \
  --source-table warehouse.source_table \
  --rule-table warehouse.module_index_rule \
  --where "dt = '2026-09-04'" \
  --es-nodes es-a.example.net,es-b.example.net \
  --es-port 9200 --es-net-ssl true --es-nodes-wan-only true
```

Blank `doc_id`/`module_id`, missing, disabled, duplicate, or structurally invalid rules go to the error stream. Thresholds are checked before either business or error documents are sent. The default zero thresholds therefore fail any error and do not persist that stream. To permit bounded errors and write them to `module_index_error`, set both limits deliberately, for example `--error-count-threshold 10000 --error-ratio-threshold 0.001`, then investigate the error index before replaying. Low thresholds are a control, not a rollback: Elasticsearch writes already made before a later task failure may need an explicit cleanup/reindex plan.

## Backfill

Backfill is deterministic over `md5(doc_id)` prefix ranges. `--batch-id` accepts `0..127`; batch 0 is `0000..01ff` and batch 127 is `fe00..ffff`. Run one selected batch:

```bash
bin/es_full_backfill.sh --batch-id 0 \
  --source-table warehouse.source_table \
  --rule-table warehouse.module_index_rule \
  --write-partitions 16
```

Run all 128 sequential batches (each failed first attempt is retried once after the first pass):

```bash
bin/es_full_backfill.sh \
  --source-table warehouse.source_table \
  --rule-table warehouse.module_index_rule
```

Per-attempt logs default to `logs/es_backfill/batch-<id>-attempt-<n>.log`; a final nonzero result prints the batch IDs still failing. Resume those IDs with `--batch-id` after addressing the cause. If the source table cannot prune on this MD5 partition predicate, each batch can trigger a full scan. First materialize a temporary source partitioned by the same 128 hash buckets, validate its count, and pass an appropriate filtered source/view; the script does not create that potentially large copy automatically.

## Elasticsearch templates, aliases, and migrations

Apply the Mid and Tail composable templates from `sql/elasticsearch/index_templates.json` before creating matching physical indexes. The examples use `refresh_interval=30s`, 5 Mid primaries/1 replica and 2 Tail primaries/1 replica, with only `module_id` and `doc_id` keyword placeholders. Replace them with the full, identical business mapping before production use. Size for roughly 20 GB per primary shard and prepare expansion before 25 GB; actual shard counts depend on retention, compression, query load, node capacity, and recovery targets.

Aliases are query-facing only. `sql/elasticsearch/alias_examples.json` shows a filtered alias for a shared Mid/Tail index, an alias for an independent Head index, and one alias spanning a bucketed Head family. For a shared alias, retain the exact `module_id` filter. Do not set aliases as Spark write targets.

To migrate a module, stop or fence its writers, take a rule-table snapshot, create and validate the destination index/template, reindex or dual-verify the module's documents, update the module's rule in a controlled reinitialization or trusted table restore workflow, then atomically adjust its read alias and resume writing. Verify counts and samples before deleting anything. The toolkit deliberately does not automate this: existing daily rules keep their original physical route, and no automatic migration, alias switch, index creation, deletion, or Elasticsearch rollback exists. Revert aliases and restore the trusted rule-table snapshot only with an operator-approved data recovery plan; overwriting the rule table alone cannot undo documents already indexed.

## Verification

Run the Maven suite where Maven/Spark dependencies are available, then run the portable shell/static checks:

```bash
mvn test
bash src/test/bash/es_full_backfill_test.sh
bash src/test/bash/assets_test.sh
bash -n bin/module_index_planner.sh bin/spark2es_daily.sh bin/es_full_backfill.sh
```

The template and alias examples are static requests only; tests parse every marked request body but never contact an Elasticsearch cluster.
