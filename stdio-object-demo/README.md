# Stdio Object Pipeline Demo

This V3 pipeline maps one EOF-delimited JSON value into a typed
`GreetingRequests` input, normalizes and composes greetings through two business steps, then renders terminal output
through Object Publish to stdout.

Build the module, then use the generated orchestrator CLI's one-shot ingest mode:

```bash
./mvnw -pl stdio-object-demo package -Dmaven.repo.local="$PWD/.m2/repository"
echo '{"name":"Mariano"}' |
  PIPELINE_CONFIG="$PWD/stdio-object-demo/pipeline.yaml" java -jar stdio-object-demo/target/quarkus-app/quarkus-run.jar \
    --ingest-once --async-timeout-minutes 1 | jq .
```

A JSON collection remains one object-ingest admission because its declared input contract is a collection:

```bash
echo '[{"name":"Mariano"},{"name":"Ada"}]' |
  PIPELINE_CONFIG="$PWD/stdio-object-demo/pipeline.yaml" java -jar stdio-object-demo/target/quarkus-app/quarkus-run.jar \
    --ingest-once --async-timeout-minutes 1 | jq .
```

Diagnostics are written to stderr; stdout is reserved for the JSON payload.

## Optional: JDK 25 Project Leyden (`aot-jar`)

Plain JVM runs stay on Quarkus's default `fast-jar`. When running on OpenJDK 25 with a Project Leyden AOT cache, package with `-Dquarkus.package.jar.type=aot-jar` and train `app.aot` against a real runtime invocation so Leyden caches `io.quarkus.*` and `org.pipelineframework.*` classes on the system classpath (do not set `aot-jar` unconditionally for uncached JVM runs, and avoid `aot.phase=build` static-init-only training which skips runtime classes).

Set `JAVA21_HOME` (or keep `JAVA_HOME` pointing at JDK 21) and `JAVA25_HOME` (pointing at OpenJDK 25) before running the commands below:

```bash
# 0. Point JAVA21_HOME and JAVA25_HOME at your JDK 21 and OpenJDK 25 installations
export JAVA21_HOME="${JAVA21_HOME:-${JAVA_HOME:?Set JAVA21_HOME or JAVA_HOME to JDK 21}}"
export JAVA25_HOME="${JAVA25_HOME:?Set JAVA25_HOME to OpenJDK 25}"

# 1. Package Java 21 bytecode with aot-jar layout
JAVA_HOME="${JAVA21_HOME}" ./mvnw -pl stdio-object-demo clean package \
  -DskipTests -Dquarkus.package.jar.type=aot-jar \
  -Dmaven.repo.local="$PWD/.m2/repository"

# 2. Train app.aot on OpenJDK 25 with a representative one-shot run
(set -o pipefail && cd stdio-object-demo/target/quarkus-app && \
  echo '[{"name":"Warmup"}]' | \
  PIPELINE_CONFIG="$PWD/../../pipeline.tpl" "${JAVA25_HOME}/bin/java" \
    -XX:AOTCacheOutput=app.aot -jar quarkus-run.jar \
    --ingest-once --async-timeout-minutes 1 >/dev/null)

# 3. Run with the trained AOT cache on the same OpenJDK 25 build
(set -o pipefail && cd stdio-object-demo/target/quarkus-app && \
  echo '[{"name":"Mariano"}]' | \
  PIPELINE_CONFIG="$PWD/../../pipeline.tpl" "${JAVA25_HOME}/bin/java" \
    -XX:AOTMode=on -XX:AOTCache=app.aot -jar quarkus-run.jar \
    --ingest-once --async-timeout-minutes 1 | jq .)
```

Run `bash scripts/verify-leyden-aot.sh` from the repository root to verify `app.aot` shared class loading end-to-end. See [JVM Packaging and Project Leyden AOT](https://pipelineframework.org/deploy/jvm-aot-packaging).
