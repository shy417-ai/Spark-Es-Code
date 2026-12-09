#!/usr/bin/env bash

set -euo pipefail

rule_table=${RULE_TABLE-default.module_index_rule}
beeline_url=${BEELINE_URL-}
es_url=${ES_URL-}
apply=false

while (($#)); do
  case "$1" in
    --apply) apply=true; shift ;;
    --rule-table|--beeline-url|--es-url)
      (($# >= 2)) && [[ "$2" != --* ]] || { printf 'Missing value for %s\n' "$1" >&2; exit 2; }
      case "$1" in
        --rule-table) rule_table=$2 ;;
        --beeline-url) beeline_url=$2 ;;
        --es-url) es_url=$2 ;;
      esac
      shift 2 ;;
    --help)
      printf 'Usage: sync_module_aliases.sh --beeline-url JDBC_URL [--rule-table TABLE] [--es-url URL --apply]\n'
      exit 0 ;;
    *) printf 'Unknown option: %s\n' "$1" >&2; exit 2 ;;
  esac
done

[[ "$rule_table" =~ ^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$ ]] ||
  { printf 'Invalid rule table: %s\n' "$rule_table" >&2; exit 2; }
[[ -n "$beeline_url" ]] || { printf 'Provide --beeline-url or BEELINE_URL\n' >&2; exit 2; }
if [[ "$apply" == true && ! "$es_url" =~ ^https?:// ]]; then
  printf 'Provide --es-url or ES_URL for --apply\n' >&2
  exit 2
fi

# Let Spark serialize the filter and identifiers instead of escaping them in Bash.
payload=$("${BEELINE_BIN-beeline}" -u "$beeline_url" --silent=true --showHeader=false --outputformat=tsv2 -e "
WITH active AS (
  SELECT CAST(module_id AS STRING) AS module_id, tier, target_index, index_prefix, bucket_count
  FROM ${rule_table}
  WHERE enabled AND length(trim(CAST(module_id AS STRING))) > 0
), targets AS (
  SELECT module_id, tier, target_index AS physical_index
  FROM active
  WHERE tier IN ('HEAD', 'MID', 'TAIL') AND bucket_count = 1 AND length(target_index) > 0
  UNION ALL
  SELECT module_id, tier, concat(index_prefix, format_string('_%03d', bucket_no)) AS physical_index
  FROM (SELECT * FROM active WHERE tier = 'HEAD' AND bucket_count BETWEEN 2 AND 1000
        AND length(index_prefix) > 0) bucketed
  LATERAL VIEW explode(sequence(0, bucket_count - 1)) buckets AS bucket_no
), actions AS (
  SELECT named_struct('add', named_struct(
    'index', physical_index,
    'alias', concat('doc_meta_module_', trim(module_id)),
    'filter', CASE WHEN tier IN ('MID', 'TAIL') THEN named_struct('term', map('module_id', module_id)) END
  )) AS action
  FROM targets
)
SELECT to_json(named_struct('actions', collect_list(action)), map('ignoreNullFields', 'true'))
FROM actions
")

[[ "$payload" == '{"actions":['*']}' && "$payload" != *$'\n'* ]] ||
  { printf 'Beeline did not return one aliases JSON object\n' >&2; exit 1; }
if [[ "$apply" == false || "$payload" == '{"actions":[]}' ]]; then
  printf '%s\n' "$payload"
  exit 0
fi

response=$(printf '%s\n' "$payload" | "${CURL_BIN-curl}" --fail --silent --show-error \
  --request POST --header 'Content-Type: application/json' --data-binary @- "${es_url%/}/_aliases")
printf '%s\n' "$response"
[[ "$response" =~ \"acknowledged\"[[:space:]]*:[[:space:]]*true ]]
