#!/usr/bin/env bash
set -euo pipefail

# Proves that representative TPF Quarkus 4 examples compile to Java 21 bytecode
# (major version 65), package cleanly with quarkus.package.jar.type=aot-jar, and
# train/boot with OpenJDK 25 Project Leyden AOT (-XX:AOTCacheOutput / -XX:AOTCache),
# loading Quarkus and TPF classes directly from app.aot (>90% shared overall, >=95%
# for io.quarkus.* and org.pipelineframework.*).
#
# Note: Quarkus's build-phase AOT shortcut (aot.phase=build / -Dquarkus.appcds.generate=true)
# exits after STATIC_INIT before Vert.x, gRPC, REST, TLS, and TPF runtime classes load
# (~39% shared). Real runtime training (-XX:AOTCacheOutput=app.aot or aot.phase=integration-tests)
# is required to capture full startup classes (~96-99% shared).

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
MVN_BIN="${MVN_BIN:-${REPO_ROOT}/mvnw}"
MAVEN_REPO_LOCAL="${MAVEN_REPO_LOCAL:-${REPO_ROOT}/.m2/repository}"

if [[ ! -x "${MVN_BIN}" ]]; then
  echo "ERROR: Maven wrapper not found or not executable at ${MVN_BIN}" >&2
  exit 1
fi

jdk_matches_major() {
  local jdk_home="$1"
  local expected="$2"
  [[ -n "${jdk_home}" && -x "${jdk_home}/bin/java" ]] || return 1
  local version_line
  version_line="$("${jdk_home}/bin/java" -version 2>&1 | head -n 1)"
  [[ "${version_line}" =~ \"${expected}(\.|\"|-) ]]
}

detect_jdk() {
  local major="$1"
  local var_name="JAVA${major}_HOME"
  local configured="${!var_name:-}"
  if jdk_matches_major "${configured}" "${major}"; then
    echo "${configured}"
    return 0
  fi

  # GitHub Actions setup-java / hosted runner conventions
  for env_cand in "JAVA_HOME_${major}_X64" "JAVA_HOME_${major}_ARM64"; do
    local val="${!env_cand:-}"
    if jdk_matches_major "${val}" "${major}"; then
      echo "${val}"
      return 0
    fi
  done

  # Homebrew keg-only OpenJDK locations on macOS
  for hb_cand in \
    "/opt/homebrew/opt/openjdk@${major}/libexec/openjdk.jdk/Contents/Home" \
    "/usr/local/opt/openjdk@${major}/libexec/openjdk.jdk/Contents/Home" \
    "/opt/homebrew/opt/openjdk/libexec/openjdk.jdk/Contents/Home" \
    "/usr/local/opt/openjdk/libexec/openjdk.jdk/Contents/Home"; do
    if jdk_matches_major "${hb_cand}" "${major}"; then
      echo "${hb_cand}"
      return 0
    fi
  done

  # macOS /usr/libexec/java_home (verify major because java_home may fall back without --failfast)
  if [[ -x /usr/libexec/java_home ]]; then
    local found
    if found="$(/usr/libexec/java_home -v "${major}" --failfast 2>/dev/null || true)" \
      && jdk_matches_major "${found}" "${major}"; then
      echo "${found}"
      return 0
    fi
  fi

  # Fallback: check current JAVA_HOME if its major version matches
  if jdk_matches_major "${JAVA_HOME:-}" "${major}"; then
    echo "${JAVA_HOME}"
    return 0
  fi

  return 1
}

verify_jdk_major() {
  local jdk_home="$1"
  local expected="$2"
  if ! jdk_matches_major "${jdk_home}" "${expected}"; then
    local version_line
    version_line="$("${jdk_home}/bin/java" -version 2>&1 | head -n 1)"
    echo "ERROR: Expected Java ${expected} at ${jdk_home}, got: ${version_line}" >&2
    exit 1
  fi
}

JAVA21_HOME="$(detect_jdk 21)" || {
  echo "ERROR: Java 21 JDK not found. Set JAVA21_HOME to a Java 21 JDK." >&2
  exit 1
}
JAVA25_HOME="$(detect_jdk 25)" || {
  echo "ERROR: Java 25 JDK not found. Set JAVA25_HOME to an OpenJDK 25 JDK." >&2
  exit 1
}

verify_jdk_major "${JAVA21_HOME}" 21
verify_jdk_major "${JAVA25_HOME}" 25

echo "Using JAVA21_HOME=${JAVA21_HOME}"
echo "Using JAVA25_HOME=${JAVA25_HOME}"
echo "Using MAVEN_REPO_LOCAL=${MAVEN_REPO_LOCAL}"

WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/tpf-leyden-aot-proof.XXXXXX")"
MONOLITH_PID=""

stop_monolith() {
  if [[ -n "${MONOLITH_PID}" ]] && kill -0 "${MONOLITH_PID}" 2>/dev/null; then
    kill "${MONOLITH_PID}" 2>/dev/null || true
    for _ in $(seq 1 50); do
      if ! kill -0 "${MONOLITH_PID}" 2>/dev/null; then
        break
      fi
      sleep 0.2
    done
    if kill -0 "${MONOLITH_PID}" 2>/dev/null; then
      kill -9 "${MONOLITH_PID}" 2>/dev/null || true
    fi
    wait "${MONOLITH_PID}" 2>/dev/null || true
  fi
  MONOLITH_PID=""
}

cleanup() {
  local exit_code=$?
  stop_monolith
  if [[ "${exit_code}" -ne 0 && -d "${WORK_DIR}" ]]; then
    for diag in stdio-train.err stdio-stderr.log monolith-train.log monolith-app.log; do
      if [[ -s "${WORK_DIR}/${diag}" ]]; then
        echo "--- Captured diagnostic (${diag}) ---" >&2
        tail -n 60 "${WORK_DIR}/${diag}" >&2 || true
      fi
    done
  fi
  rm -rf "${WORK_DIR}"
}
trap cleanup EXIT

verify_java21_bytecode() {
  local classes_dir="$1"
  local sample_class
  sample_class="$(find "${classes_dir}" -type f -name '*.class' ! -name 'module-info.class' | sort | sed -n '1p')"
  if [[ -z "${sample_class}" ]]; then
    echo "ERROR: No compiled .class files found under ${classes_dir}" >&2
    exit 1
  fi
  local major_line
  major_line="$("${JAVA21_HOME}/bin/javap" -v "${sample_class}" | grep -m1 'major version:' || true)"
  if [[ ! "${major_line}" =~ major\ version:\ 65$ ]]; then
    echo "ERROR: Expected Java 21 bytecode (major version: 65) in ${sample_class}, got: ${major_line}" >&2
    exit 1
  fi
  echo "Verified Java 21 bytecode (${major_line##* }) in ${sample_class#${REPO_ROOT}/}"
}

wait_for_monolith_https() {
  local port="$1"
  local pid="$2"
  local log_path="$3"
  local label="$4"

  python3 - "${port}" "${pid}" "${log_path}" "${label}" <<'PY'
import os
import ssl
import sys
import time
import urllib.error
import urllib.request

port = int(sys.argv[1])
pid = int(sys.argv[2])
log_path = sys.argv[3]
label = sys.argv[4]
url = f"https://127.0.0.1:{port}/pipeline/interactions/pending?stepId=ProcessCreatePendingApprovalService"

ctx = ssl.create_default_context()
ctx.check_hostname = False
ctx.verify_mode = ssl.CERT_NONE

deadline = time.monotonic() + 30.0
last_err = None
while time.monotonic() < deadline:
    try:
        os.kill(pid, 0)
    except OSError:
        with open(log_path, "r", encoding="utf-8", errors="replace") as f:
            sys.exit(f"ERROR [{label}]: Process exited prematurely:\n{f.read()}")
    try:
        req = urllib.request.Request(url, headers={"x-tenant-id": "restaurant-demo"})
        with urllib.request.urlopen(req, context=ctx, timeout=2.0) as resp:
            body = resp.read().decode("utf-8", errors="replace")
            if resp.status == 200:
                print(f"Verified {label} HTTPS readiness (HTTP 200): {body[:120]}")
                sys.exit(0)
    except urllib.error.HTTPError as e:
        last_err = f"HTTP {e.code}"
    except Exception as e:
        last_err = str(e)
    time.sleep(0.15)

with open(log_path, "r", encoding="utf-8", errors="replace") as f:
    sys.exit(f"ERROR [{label}]: Timed out waiting for {url} ({last_err}):\n{f.read()}")
PY
}

verify_aot_logs() {
  local app_name="$1"
  local aot_cache="$2"
  local aot_log="$3"
  local classload_log="$4"
  local app_log="$5"

  python3 - "${app_name}" "${aot_cache}" "${aot_log}" "${classload_log}" "${app_log}" <<'PY'
import os
import re
import sys

app_name, aot_cache, aot_log_path, classload_log_path, app_log_path = sys.argv[1:6]

if not os.path.isfile(aot_cache):
    sys.exit(f"ERROR [{app_name}]: AOT cache missing at {aot_cache}")

size_bytes = os.path.getsize(aot_cache)
size_mb = size_bytes / (1024 * 1024)
# A fast-jar JDK-only cache or build-phase static-init cache is ~41-44 MB;
# a full runtime-trained aot-jar cache with Quarkus + TPF classes is ~80+ MB.
if size_bytes < 55 * 1024 * 1024:
    sys.exit(
        f"ERROR [{app_name}]: app.aot is only {size_mb:.1f} MB (< 55 MB). "
        "This usually indicates fast-jar packaging or static-init-only training (aot.phase=build)."
    )

with open(aot_log_path, "r", encoding="utf-8", errors="replace") as f:
    aot_log = f.read()

for marker in ("Opened AOT cache app.aot.", "Using AOT-linked classes: true"):
    if marker not in aot_log:
        sys.exit(f"ERROR [{app_name}]: Expected '{marker}' in {aot_log_path}")

total = 0
total_shared = 0
quarkus_total = 0
quarkus_shared = 0
tpf_total = 0
tpf_shared = 0

line_re = re.compile(r"\[class,load\]\s+(\S+)\s+source:\s+(.+)")
with open(classload_log_path, "r", encoding="utf-8", errors="replace") as f:
    for line in f:
        m = line_re.search(line)
        if not m:
            continue
        cls_name, src = m.group(1), m.group(2)
        is_shared = "shared objects file" in src
        total += 1
        if is_shared:
            total_shared += 1
        if cls_name.startswith("io.quarkus."):
            quarkus_total += 1
            if is_shared:
                quarkus_shared += 1
        elif cls_name.startswith("org.pipelineframework."):
            tpf_total += 1
            if is_shared:
                tpf_shared += 1

if total == 0:
    sys.exit(f"ERROR [{app_name}]: No [class,load] entries parsed from {classload_log_path}")

total_pct = (total_shared / total) * 100.0
quarkus_pct = (quarkus_shared / quarkus_total) * 100.0 if quarkus_total else 0.0
tpf_pct = (tpf_shared / tpf_total) * 100.0 if tpf_total else 0.0

started_ms = "n/a"
if os.path.isfile(app_log_path):
    with open(app_log_path, "r", encoding="utf-8", errors="replace") as f:
        m = re.search(r"started in\s+([0-9.]+)s", f.read())
        if m:
            started_ms = f"{float(m.group(1)) * 1000:.0f} ms"

print(
    f"PASS [{app_name}]: app.aot={size_mb:.1f} MB | "
    f"shared={total_shared}/{total} ({total_pct:.1f}%) | "
    f"io.quarkus.*={quarkus_shared}/{quarkus_total} ({quarkus_pct:.1f}%) | "
    f"org.pipelineframework.*={tpf_shared}/{tpf_total} ({tpf_pct:.1f}%) | "
    f"quarkus_started={started_ms}"
)

if total_pct < 90.0:
    sys.exit(f"ERROR [{app_name}]: Total shared class ratio {total_pct:.1f}% is below 90.0%")
if quarkus_shared < 1000 or quarkus_pct < 95.0:
    sys.exit(
        f"ERROR [{app_name}]: io.quarkus.* shared ratio {quarkus_shared}/{quarkus_total} ({quarkus_pct:.1f}%) "
        "failed threshold (>= 1000 classes and >= 95.0%)"
    )
if tpf_shared < 500 or tpf_pct < 95.0:
    sys.exit(
        f"ERROR [{app_name}]: org.pipelineframework.* shared ratio {tpf_shared}/{tpf_total} ({tpf_pct:.1f}%) "
        "failed threshold (>= 500 classes and >= 95.0%)"
    )
PY
}

echo ""
echo "=== 1/2: stdio-object-demo (Java 21 aot-jar -> JDK 25 runtime AOT training + proof) ==="
JAVA_HOME="${JAVA21_HOME}" "${MVN_BIN}" -f "${REPO_ROOT}/pom.xml" \
  -pl stdio-object-demo \
  -DskipTests \
  -Dquarkus.package.jar.type=aot-jar \
  -Dmaven.repo.local="${MAVEN_REPO_LOCAL}" \
  clean package

verify_java21_bytecode "${REPO_ROOT}/stdio-object-demo/target/classes"

STDIO_APP_DIR="${REPO_ROOT}/stdio-object-demo/target/quarkus-app"
STDIO_AOT_LOG="${WORK_DIR}/stdio-aot.log"
STDIO_CL_LOG="${WORK_DIR}/stdio-classload.log"
STDIO_STDERR="${WORK_DIR}/stdio-stderr.log"
STDIO_STDOUT="${WORK_DIR}/stdio-stdout.log"

echo "Training app.aot on OpenJDK 25 for stdio-object-demo..."
(
  cd "${STDIO_APP_DIR}"
  rm -f app.aot
  PIPELINE_CONFIG="${REPO_ROOT}/stdio-object-demo/pipeline.tpl" \
    "${JAVA25_HOME}/bin/java" \
    -XX:AOTCacheOutput=app.aot \
    -jar quarkus-run.jar \
    --ingest-once --async-timeout-minutes 1 \
    <<< '[{"name":"Warmup"}]' \
    > /dev/null \
    2> "${WORK_DIR}/stdio-train.err"
)

echo "Verifying AOT-cached execution on OpenJDK 25 for stdio-object-demo..."
(
  cd "${STDIO_APP_DIR}"
  PIPELINE_CONFIG="${REPO_ROOT}/stdio-object-demo/pipeline.tpl" \
    "${JAVA25_HOME}/bin/java" \
    -XX:AOTMode=on \
    -XX:AOTCache=app.aot \
    -Xlog:aot:file="${STDIO_AOT_LOG}" \
    -Xlog:class+load=info:file="${STDIO_CL_LOG}" \
    -jar quarkus-run.jar \
    --ingest-once --async-timeout-minutes 1 \
    <<< '[{"name":"Leyden"}]' \
    > "${STDIO_STDOUT}" \
    2> "${STDIO_STDERR}"
)

python3 - "${STDIO_STDOUT}" <<'PY'
import json
import sys

with open(sys.argv[1], "r", encoding="utf-8") as f:
    lines = [line.strip() for line in f if line.strip()]

json_candidates = [line for line in lines if line.startswith("{") or line.startswith("[")]
if not json_candidates:
    sys.exit(f"ERROR [stdio-object-demo]: Expected JSON output on stdout, got:\n{lines}")

payload = json.loads(json_candidates[-1])
serialized = json.dumps(payload)
if "Leyden" not in serialized:
    sys.exit(f"ERROR [stdio-object-demo]: Expected greeting for 'Leyden' in output, got: {serialized}")
print(f"Verified stdio-object-demo JSON output: {serialized}")
PY

verify_aot_logs \
  "stdio-object-demo" \
  "${STDIO_APP_DIR}/app.aot" \
  "${STDIO_AOT_LOG}" \
  "${STDIO_CL_LOG}" \
  "${STDIO_STDERR}"

echo ""
echo "=== 2/2: restaurant-approval/monolith-svc (Java 21 aot-jar -> JDK 25 runtime AOT training + proof) ==="
JAVA_HOME="${JAVA21_HOME}" "${MVN_BIN}" -f "${REPO_ROOT}/pom.xml" \
  -pl restaurant-approval/monolith-svc -am \
  -DskipTests \
  -Dquarkus.package.jar.type=aot-jar \
  -Dmaven.repo.local="${MAVEN_REPO_LOCAL}" \
  clean package

verify_java21_bytecode "${REPO_ROOT}/restaurant-approval/monolith-svc/target/classes"

MONO_APP_DIR="${REPO_ROOT}/restaurant-approval/monolith-svc/target/quarkus-app"
MONO_AOT_LOG="${WORK_DIR}/monolith-aot.log"
MONO_CL_LOG="${WORK_DIR}/monolith-classload.log"
MONO_TRAIN_LOG="${WORK_DIR}/monolith-train.log"
MONO_OUT_LOG="${WORK_DIR}/monolith-app.log"
DEV_CERTS_DIR="${REPO_ROOT}/restaurant-approval/target/dev-certs"

MONO_TRAIN_PORT="$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')"

echo "Training app.aot on OpenJDK 25 for restaurant-approval/monolith-svc..."
(
  cd "${MONO_APP_DIR}"
  rm -f app.aot
  exec "${JAVA25_HOME}/bin/java" \
    -XX:AOTCacheOutput=app.aot \
    -Dquarkus.http.ssl-port="${MONO_TRAIN_PORT}" \
    -Dpipeline.module.monolith-svc.port="${MONO_TRAIN_PORT}" \
    -Dquarkus.otel.sdk.disabled=true \
    -Dquarkus.tls.pipeline-server.key-store.p12.path="${DEV_CERTS_DIR}/monolith-svc/server-keystore.p12" \
    -Dquarkus.tls.pipeline-client.trust-store.jks.path="${DEV_CERTS_DIR}/orchestrator-svc/client-truststore.jks" \
    -jar quarkus-run.jar \
    > "${MONO_TRAIN_LOG}" 2>&1
) &
MONOLITH_PID=$!

wait_for_monolith_https "${MONO_TRAIN_PORT}" "${MONOLITH_PID}" "${MONO_TRAIN_LOG}" "restaurant-approval/monolith-svc (training)"
# Graceful SIGTERM triggers Leyden AOT cache assembly on exit.
stop_monolith

MONO_RUN_PORT="$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')"

echo "Verifying AOT-cached execution on OpenJDK 25 for restaurant-approval/monolith-svc..."
(
  cd "${MONO_APP_DIR}"
  exec "${JAVA25_HOME}/bin/java" \
    -XX:AOTMode=on \
    -XX:AOTCache=app.aot \
    -Xlog:aot:file="${MONO_AOT_LOG}" \
    -Xlog:class+load=info:file="${MONO_CL_LOG}" \
    -Dquarkus.http.ssl-port="${MONO_RUN_PORT}" \
    -Dpipeline.module.monolith-svc.port="${MONO_RUN_PORT}" \
    -Dquarkus.otel.sdk.disabled=true \
    -Dquarkus.tls.pipeline-server.key-store.p12.path="${DEV_CERTS_DIR}/monolith-svc/server-keystore.p12" \
    -Dquarkus.tls.pipeline-client.trust-store.jks.path="${DEV_CERTS_DIR}/orchestrator-svc/client-truststore.jks" \
    -jar quarkus-run.jar \
    > "${MONO_OUT_LOG}" 2>&1
) &
MONOLITH_PID=$!

wait_for_monolith_https "${MONO_RUN_PORT}" "${MONOLITH_PID}" "${MONO_OUT_LOG}" "restaurant-approval/monolith-svc (AOT)"
stop_monolith

verify_aot_logs \
  "restaurant-approval/monolith-svc" \
  "${MONO_APP_DIR}/app.aot" \
  "${MONO_AOT_LOG}" \
  "${MONO_CL_LOG}" \
  "${MONO_OUT_LOG}"

echo ""
echo "All Project Leyden aot-jar proofs passed."
