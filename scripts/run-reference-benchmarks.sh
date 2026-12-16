#!/usr/bin/env bash
set -euo pipefail

profile_args=()
case "${1:-}" in
    pilot) pattern='.*\.H1JmhBenchmarks\..*'; expected_cases=45 ;;
    gc)
        pattern='.*\.H1JmhBenchmarks\.upcastEvents$'
        expected_cases=25
        profile_args=(-prof gc -jvmArgs '-Xms512m -Xmx512m')
        ;;
    components) pattern='.*\.H1ComponentJmhBenchmarks\..*'; expected_cases=43 ;;
    projections) pattern='.*\.SchemaEvolutionJmhBenchmarks\.h7RebuildProjections$'; expected_cases=6 ;;
    *) echo "Usage: bash scripts/run-reference-benchmarks.sh {pilot|gc|components|projections}" >&2; exit 2 ;;
esac
suite=$1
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

if [[ -z ${JAVA_HOME:-} ]]; then
    javac_path=$(command -v javac)
    JAVA_HOME=$(dirname "$(dirname "$(readlink -f "$javac_path")")")
fi
export JAVA_HOME
java="$JAVA_HOME/bin/java"
javac_version=$("$JAVA_HOME/bin/javac" -version 2>&1)
if [[ ! $javac_version =~ ^javac\ 21([.]|$) ]]; then
    echo "Set JAVA_HOME to OpenJDK 21. Found: $javac_version" >&2
    exit 1
fi
java_runtime=$("$java" -version 2>&1)
maven_version=$(mvn -B --version 2>&1)

run_id=$(date -u +%Y%m%dT%H%M%SZ)
output="results/reference/$suite/$run_id"
mkdir -p "$(dirname "$output")"
mkdir "$output"

if [[ $suite == components ]]; then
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
    PGPASSWORD="$DB_PASSWORD" psql -X -w -v ON_ERROR_STOP=1 \
        -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -d "$DB_NAME" > "$output/postgres-settings.txt" <<'SQL'
SELECT version();
SELECT name, setting, unit FROM pg_settings
WHERE name IN ('shared_buffers', 'work_mem', 'effective_cache_size', 'io_method',
               'io_workers', 'effective_io_concurrency', 'fsync',
               'synchronous_commit', 'full_page_writes', 'wal_level', 'max_wal_size',
               'checkpoint_timeout', 'max_connections', 'jit')
ORDER BY name;
SQL
fi

{
    lscpu
    free -h
    lsblk -o NAME,SIZE,ROTA,TYPE,FSTYPE,MOUNTPOINTS
    findmnt -T "$PWD"
} > "$output/system.txt"

python3 - "$output" "$suite" "$run_id" "$java_runtime" "$maven_version" <<'PY'
import json
import platform
import socket
import subprocess
import sys
from pathlib import Path

output, suite, run_id, java, maven = sys.argv[1:]
metadata = {
    "environment": "reference-linux",
    "suite": suite,
    "runIdUtc": run_id,
    "gitCommit": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
    "gitDirty": bool(subprocess.check_output(["git", "status", "--porcelain"], text=True).strip()),
    "hostname": socket.gethostname(),
    "operatingSystem": platform.freedesktop_os_release()["PRETTY_NAME"],
    "kernel": platform.release(),
    "architecture": platform.machine(),
    "javaVersion": java,
    "mavenVersion": maven,
    "jmhSettings": {"forks": 3, "warmupIterations": 5, "measurementIterations": 10,
                    "warmupDuration": "1s", "measurementDuration": "1s"},
}
if suite == "gc":
    metadata["jmhSettings"].update(profiler="gc", jvmArgs=["-Xms512m", "-Xmx512m"])
Path(output, "environment.json").write_text(json.dumps(metadata, indent=2) + "\n", encoding="utf-8")
PY

mvn -B -Pbenchmarks -DskipTests clean package 2>&1 | tee "$output/build.log"
"$java" -jar target/benchmarks.jar "$pattern" -f 3 -wi 5 -i 10 -w 1s -r 1s "${profile_args[@]}" \
    -foe true -rf json -rff "$output/jmh-results.json" 2>&1 | tee "$output/jmh-console.log"

python3 - "$output/jmh-results.json" "$expected_cases" "$suite" <<'PY'
import json
import sys
from pathlib import Path

results = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
if len(results) != int(sys.argv[2]):
    raise SystemExit(f"Expected {sys.argv[2]} JMH results, got {len(results)}")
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
