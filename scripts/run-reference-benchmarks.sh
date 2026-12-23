#!/usr/bin/env bash
set -euo pipefail

profile_args=()
heap_args=(-Xms4g -Xmx4g)
case "${1:-}" in
    pilot) pattern='.*\.H1JmhBenchmarks\..*'; expected_cases=45 ;;
    gc)
        pattern='.*\.H1JmhBenchmarks\.upcastEvents$'
        expected_cases=25
        profile_args=(-prof gc)
        ;;
    components) pattern='.*\.H1ComponentJmhBenchmarks\..*'; expected_cases=43 ;;
    projections) pattern='.*\.SchemaEvolutionJmhBenchmarks\.h7RebuildProjections$'; expected_cases=6 ;;
    experiment|profile) ;;
    *)
        echo "Usage: bash scripts/run-reference-benchmarks.sh {pilot|gc|components|projections|experiment|profile} [experiment arguments]" >&2
        exit 2
        ;;
esac
suite=$1
shift
if [[ $suite == experiment || $suite == profile ]]; then
    for argument in "$@"; do
        if [[ $argument == --output || $argument == --jfr ]]; then
            echo "The reference runner chooses the output directory. Use the profile suite for JFR." >&2
            exit 2
        fi
    done
    experiment_args=("$@")
    if (( ${#experiment_args[@]} == 0 )); then
        experiment_args=(all)
    fi
    if [[ $suite == profile ]]; then
        experiment_args+=(--jfr)
    fi
elif (( $# > 0 )); then
    echo "The $suite suite takes no additional arguments." >&2
    exit 2
fi
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

if [[ $(uname -s) != Linux ]] || grep -Eqi 'microsoft-standard|wsl' /proc/sys/kernel/osrelease; then
    echo "Run the reference calibration directly in the Ubuntu VM." >&2
    exit 1
fi
# shellcheck source=/dev/null
source /etc/os-release
if [[ $ID != ubuntu || $VERSION_ID != 26.04 ]]; then
    echo "The reference environment uses Ubuntu 26.04 LTS." >&2
    exit 1
fi

exec 9>"${XDG_RUNTIME_DIR:-/tmp}/eventstore-reference-$UID.lock"
if ! flock -n 9; then
    echo "Another reference benchmark or fsync test is running." >&2
    exit 1
fi
unset JAVA_TOOL_OPTIONS JDK_JAVA_OPTIONS _JAVA_OPTIONS

if [[ -z ${JAVA_HOME:-} ]]; then
    if ! javac_path=$(command -v javac); then
        echo "OpenJDK 21 javac is missing from PATH. Set JAVA_HOME to the JDK installation." >&2
        exit 1
    fi
    JAVA_HOME=$(dirname "$(dirname "$(readlink -f "$javac_path")")")
fi
export JAVA_HOME
java="$JAVA_HOME/bin/java"
if ! javac_version=$("$JAVA_HOME/bin/javac" -version 2>&1); then
    printf 'Could not run javac from JAVA_HOME=%s\n%s\n' "$JAVA_HOME" "$javac_version" >&2
    exit 1
fi
if [[ ! $javac_version =~ ^javac\ 21([.]|$) ]]; then
    echo "Set JAVA_HOME to OpenJDK 21. Found: $javac_version" >&2
    exit 1
fi
if ! java_runtime=$("$java" -version 2>&1); then
    printf 'Could not run java from JAVA_HOME=%s\n%s\n' "$JAVA_HOME" "$java_runtime" >&2
    exit 1
fi
if ! maven_version=$(mvn -B --version 2>&1); then
    printf 'Could not run Maven. Check that mvn is on PATH.\n%s\n' "$maven_version" >&2
    exit 1
fi

run_id=$(date -u +%Y%m%dT%H%M%SZ)
output="results/reference/$suite/$run_id"
if [[ $suite == experiment || $suite == profile ]]; then
    for argument in "${experiment_args[@]}"; do
        if [[ $argument == --posthoc ]]; then
            output="results/reference/posthoc/$suite/$run_id"
            break
        fi
    done
fi
mkdir -p "$(dirname "$output")"

if [[ $suite == components || $suite == experiment || $suite == profile ]]; then
    export DB_HOST="${DB_HOST:-127.0.0.1}" DB_PORT="${DB_PORT:-5432}"
    : "${DB_NAME:?Export DB_NAME}" "${DB_USER:?Export DB_USER}" "${DB_PASSWORD:?Export DB_PASSWORD}"
    case "$DB_HOST" in
        localhost|127.0.0.1|::1) ;;
        *) echo "Use a loopback connection to PostgreSQL on the reference VM." >&2; exit 1 ;;
    esac
    db_version=$(PGPASSWORD="$DB_PASSWORD" psql -X -w -v ON_ERROR_STOP=1 \
        -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -d "$DB_NAME" -Atc 'SHOW server_version_num')
    if [[ ! $db_version =~ ^18[0-9]{4}$ ]]; then
        echo "The reference environment uses PostgreSQL 18. Found server_version_num=$db_version." >&2
        exit 1
    fi
    postgres_settings=$(PGPASSWORD="$DB_PASSWORD" psql -X -w -v ON_ERROR_STOP=1 \
        -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -d "$DB_NAME" <<'SQL'
SELECT version();
SELECT name, setting, unit FROM pg_settings
WHERE name IN ('shared_buffers', 'work_mem', 'effective_cache_size', 'io_method',
               'io_workers', 'effective_io_concurrency', 'fsync', 'wal_sync_method',
               'synchronous_commit', 'full_page_writes', 'wal_level', 'max_wal_size',
               'checkpoint_timeout', 'max_connections', 'jit')
ORDER BY name;
SQL
)
fi

if [[ $suite == experiment || $suite == profile ]]; then
    mvn -B -Pbenchmarks -DskipTests clean package
    status=0
    "$java" "${heap_args[@]}" -cp target/benchmarks.jar com.eventstore.experiment.ExperimentRunner \
        "${experiment_args[@]}" --output "$output" || status=$?
    if [[ -f $output/environment.json ]]; then
        printf '%s\n' "$postgres_settings" > "$output/postgres-settings.txt"
        python3 scripts/record-reference-system.py "$output"
        if (( status == 0 )); then
            touch "$output/complete"
        fi
    fi
    exit "$status"
fi

mkdir "$output"
if [[ $suite == components ]]; then
    printf '%s\n' "$postgres_settings" > "$output/postgres-settings.txt"
fi

python3 - "$output" "$suite" "$run_id" "$java_runtime" "$maven_version" "${heap_args[@]}" <<'PY'
import json
import platform
import socket
import subprocess
import sys
from pathlib import Path

output, suite, run_id, java, maven, *heap_args = sys.argv[1:]
metadata = {
    "environment": "reference-linux",
    "suite": suite,
    "runIdUtc": run_id,
    "gitCommit": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
    "gitDirty": bool(subprocess.check_output(
        ["git", "status", "--porcelain", "--untracked-files=normal", "--", ":/", ":(top,exclude)results"],
        text=True).strip()),
    "hostname": socket.gethostname(),
    "operatingSystem": platform.freedesktop_os_release()["PRETTY_NAME"],
    "kernel": platform.release(),
    "architecture": platform.machine(),
    "javaVersion": java,
    "mavenVersion": maven,
    "jfr": False,
    "jmhSettings": {"forks": 3, "warmupIterations": 5, "measurementIterations": 10,
                    "warmupDuration": "1s", "measurementDuration": "1s", "jvmArgs": heap_args},
}
if suite == "gc":
    metadata["jmhSettings"]["profiler"] = "gc"
Path(output, "environment.json").write_text(json.dumps(metadata, indent=2) + "\n", encoding="utf-8")
PY
python3 scripts/record-reference-system.py "$output"

mvn -B -Pbenchmarks -DskipTests clean package 2>&1 | tee "$output/build.log"
"$java" -jar target/benchmarks.jar "$pattern" -f 3 -wi 5 -i 10 -w 1s -r 1s \
    -jvmArgs "${heap_args[*]}" "${profile_args[@]}" \
    -foe true -rf json -rff "$output/jmh-results.json" 2>&1 | tee "$output/jmh-console.log"

python3 - "$output/jmh-results.json" "$expected_cases" "$suite" "${heap_args[@]}" <<'PY'
import json
import sys
from pathlib import Path

results = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
if len(results) != int(sys.argv[2]):
    raise SystemExit(f"Expected {sys.argv[2]} JMH results, got {len(results)}")
for row in results:
    if row.get("jvmArgs") != sys.argv[4:]:
        raise SystemExit(f"Unexpected fork JVM arguments for {row['benchmark']} {row['params']}")
if sys.argv[3] == "gc":
    required = {"gc.alloc.rate.norm", "gc.count"}
    for row in results:
        if not required.issubset(row.get("secondaryMetrics", {})):
            raise SystemExit(f"Missing GC metrics for {row['benchmark']} {row['params']}")
PY
if [[ $suite == gc ]]; then
    python3 scripts/cost-model.py --upcast-only --upcast-results "$output/jmh-results.json" \
        --output "$output/analysis.txt" --residual-plot "$output/residuals.svg"
fi
touch "$output/complete"
echo "Reference results saved to $output"
