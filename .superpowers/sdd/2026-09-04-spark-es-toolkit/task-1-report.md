# Task 1 Report: Maven Foundation and Strict Configuration

## Implementation summary

- Added the Maven module with Java 8 bytecode, Scala 2.12.15, Spark 3.3.2, Elasticsearch-Hadoop 7.17.17, and ScalaTest 3.2.18 version properties.
- Added provided Spark SQL/Hive and Elasticsearch-Hadoop dependencies, ScalaTest, Scala compilation, ScalaTest execution, and shaded-JAR service-resource handling.
- Added strict CLI parsing, CLI/environment/default precedence, typed planner/writer configs, validation, secret-value redaction, and ES option extraction.
- Added the requested non-secret example configuration and repository ignore rules.

## TDD evidence

### RED

1. Added `src/test/scala/com/example/sparkes/config/CliSpec.scala` before adding configuration production classes.
2. Ran:

   ```text
   mvn -q -DwildcardSuites=com.example.sparkes.config.CliSpec test
   ```

   The initial sandbox invocation exited 1 before compilation:

   ```text
   [ERROR] Could not create local repository at /Users/shenhuayu/.m2/repository
   ```

3. The approved retry was allowed to bootstrap dependencies for the agreed bounded window. Maven emitted no output and was interrupted with exit 130 before it reached the expected missing-symbol compiler failure. No configuration implementation existed while that retry was running.

### GREEN / verification

The same focused Maven command was retried after implementation under the same bounded policy. It again emitted no output during dependency bootstrap and was interrupted with exit 130; this is not a passing Maven test result.

The following bounded static and executable checks passed instead:

```text
git diff --check && xmllint --noout pom.xml
exit 0

scalac -d <temporary-directory> Cli.scala PlannerConfig.scala WriterConfig.scala
Scala compiler version 2.12.17
exit 0

scala -nc -cp <temporary-directory> -e '<three requested configuration assertions>'
manual configuration checks passed
exit 0
```

The manual assertions covered CLI precedence, `daily` requiring `batch-id`, and rejection of writer batch id `128`.

## Files changed

- `pom.xml`
- `.gitignore`
- `conf/application-example.conf`
- `src/main/scala/com/example/sparkes/config/Cli.scala`
- `src/main/scala/com/example/sparkes/config/PlannerConfig.scala`
- `src/main/scala/com/example/sparkes/config/WriterConfig.scala`
- `src/test/scala/com/example/sparkes/config/CliSpec.scala`

## Self-review

- Confirmed the requested case-class field names and types match the task brief exactly.
- Confirmed duplicate/missing options, invalid modes/planner types/booleans/tables/batches/partitions/thresholds are rejected.
- Confirmed Spark and Elasticsearch connector dependencies are `provided`, so the shade build will not bundle them.
- Confirmed the sample configuration has no username/password values and the ignore rules include the required build, IDE, log, environment, and credential patterns.
- Confirmed XML is well-formed and the Scala configuration sources compile with local Scala 2.12.17.

## Concerns

- Maven dependency resolution did not complete within the parent-authorized bounded window, so Maven/ScalaTest GREEN evidence is unavailable. A later environment with a warm or reachable Maven cache should run `mvn -q -DwildcardSuites=com.example.sparkes.config.CliSpec test`.
- The provided test suite contains the three required acceptance cases; additional strict-validation cases are implemented but were not added as tests because the task brief limited the requested test file contents.

## Fix round 1: review findings

### What changed

- Replaced generic `es-` prefix acceptance with an explicit allow-list for the seven ES settings present in the example configuration.
- Made whitespace-only CLI values invalid, so `--batch-id "  "` cannot be converted to an absent optional value.
- Normalized permitted CLI (`--es-net-ssl`) and environment (`ES_NET_SSL`) ES names to connector keys (`es.net.ssl`).

### Covering tests

Added `CliSpec` cases for unknown ES options, an explicitly blank writer batch id, and dotted `esOptions` keys from both CLI and environment values.

### RED evidence

Before the fix, the local Scala reproduction command was:

```text
workspace_tmp=$(mktemp -d /private/tmp/sparkes-config-red-XXXXXX) && scalac -d "$workspace_tmp" ... && scala -nc -cp "$workspace_tmp" -e '<new regression assertions>'
```

It exited 1 with:

```text
java.lang.AssertionError: assertion failed
```

The first assertion expected `--es-noeds` to be rejected; the implementation accepted it.

### GREEN / static verification

Maven was not run, per the instruction to avoid more dependency downloads. The bounded local verification command was:

```text
workspace_tmp=$(mktemp -d /private/tmp/sparkes-config-green-XXXXXX) && scalac -d "$workspace_tmp" src/main/scala/com/example/sparkes/config/Cli.scala src/main/scala/com/example/sparkes/config/PlannerConfig.scala src/main/scala/com/example/sparkes/config/WriterConfig.scala && scala -nc -cp "$workspace_tmp" -e '<all original and new assertions>' && git diff --check && xmllint --noout pom.xml
```

Output and result:

```text
configuration regression checks passed
exit 0
```
