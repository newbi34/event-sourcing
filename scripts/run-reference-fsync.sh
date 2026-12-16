#!/usr/bin/env bash
set -euo pipefail

if (( $# > 1 )); then
    echo "Usage: bash scripts/run-reference-fsync.sh [scratch directory on the WAL filesystem]" >&2
    exit 2
fi
scratch=$(realpath -e -- "${1:-/var/tmp}")
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

if [[ $(uname -s) != Linux ]] || grep -Eqi 'microsoft-standard|wsl' /proc/sys/kernel/osrelease; then
    echo "Run the fsync test directly on the reference VM." >&2
    exit 1
fi
exec 9>"${XDG_RUNTIME_DIR:-/tmp}/eventstore-reference-$UID.lock"
if ! flock -n 9; then
    echo "Another reference benchmark or fsync test is running." >&2
    exit 1
fi

pg_test_fsync=/usr/lib/postgresql/18/bin/pg_test_fsync
if [[ ! -x $pg_test_fsync ]]; then
    echo "The PostgreSQL 18 pg_test_fsync binary is missing at $pg_test_fsync." >&2
    exit 1
fi
settings=$(sudo -n -u postgres psql -X -w -v ON_ERROR_STOP=1 -At -F $'\t' \
    -h /var/run/postgresql -p "${DB_PORT:-5432}" -d postgres \
    -c "SELECT current_setting('data_directory'), current_setting('server_version_num'),
               current_setting('wal_sync_method'), current_setting('synchronous_commit'),
               current_setting('fsync')")
IFS=$'\t' read -r data_directory server_version wal_sync_method synchronous_commit fsync <<< "$settings"
if [[ ! $server_version =~ ^18[0-9]{4}$ ]]; then
    echo "The fsync test expects PostgreSQL 18. Found server_version_num=$server_version." >&2
    exit 1
fi
data_directory=$(sudo -n -u postgres realpath -e -- "$data_directory")
wal_directory=$(sudo -n -u postgres realpath -e -- "$data_directory/pg_wal")
if [[ ! -d $scratch || ! -w $scratch ||
      $scratch == "$data_directory" || $scratch == "$data_directory/"* ||
      $scratch == "$wal_directory" || $scratch == "$wal_directory/"* ]]; then
    echo "Use a writable scratch directory outside the PostgreSQL data and WAL directories." >&2
    exit 1
fi
wal_device=$(sudo -n -u postgres stat -L -c %d -- "$wal_directory")
if [[ $(stat -L -c %d -- "$scratch") != "$wal_device" ]]; then
    echo "The scratch directory and $wal_directory are on different filesystems. Pass a writable directory on the WAL filesystem." >&2
    exit 1
fi
wal_mount=$(sudo -n -u postgres findmnt -n -T "$wal_directory" -o TARGET,SOURCE,FSTYPE,OPTIONS)

run_id=$(date -u +%Y%m%dT%H%M%SZ)
output="results/reference/fsync/$run_id"
mkdir -p "$(dirname "$output")"
mkdir "$output"
scratch_directory=$(mktemp -d -- "$scratch/eventstore-fsync.XXXXXXXX")
scratch_file="$scratch_directory/pg_test_fsync.out"
trap 'rm -f -- "$scratch_file"; rmdir -- "$scratch_directory"' EXIT

python3 - "$output" "$run_id" "$wal_directory" "$wal_mount" "$scratch" \
    "$server_version" "$wal_sync_method" "$synchronous_commit" "$fsync" <<'PY'
import json
import socket
import subprocess
import sys
from pathlib import Path

output, run_id, wal, mount, scratch, version, method, commit, fsync = sys.argv[1:]
metadata = {
    "environment": "reference-linux",
    "suite": "fsync",
    "runIdUtc": run_id,
    "hostname": socket.gethostname(),
    "gitCommit": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
    "walDirectory": wal,
    "walMount": mount,
    "scratchDirectory": scratch,
    "postgresql": {"server_version_num": version, "wal_sync_method": method,
                   "synchronous_commit": commit, "fsync": fsync},
    "secondsPerTest": 5,
}
Path(output, "environment.json").write_text(json.dumps(metadata, indent=2) + "\n", encoding="utf-8")
PY
python3 scripts/record-reference-system.py "$output"
printf 'WAL mount: %s\n' "$wal_mount" >> "$output/system.txt"

{
    "$pg_test_fsync" --version
    printf 'PostgreSQL wal_sync_method=%s, synchronous_commit=%s, fsync=%s\n' \
        "$wal_sync_method" "$synchronous_commit" "$fsync"
    "$pg_test_fsync" -s 5 -f "$scratch_file"
} 2>&1 | tee "$output/pg_test_fsync.txt"
touch "$output/complete"
echo "Reference fsync results saved to $output"
