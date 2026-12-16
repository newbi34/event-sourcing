#!/usr/bin/env python3
"""Record reference VM and filesystem metadata alongside a benchmark run."""

import json
import os
import subprocess
import sys
from pathlib import Path
from urllib.error import URLError
from urllib.request import ProxyHandler, Request, build_opener


def gce_metadata(key: str) -> str | None:
    request = Request(
        f"http://169.254.169.254/computeMetadata/v1/instance/{key}",
        headers={"Metadata-Flavor": "Google"},
    )
    try:
        with build_opener(ProxyHandler({})).open(request, timeout=2) as response:
            if response.headers.get("Metadata-Flavor") == "Google":
                return response.read().decode().strip().rsplit("/", 1)[-1]
    except (URLError, TimeoutError):
        pass
    return None


def main(output: Path) -> None:
    environment = output / "environment.json"
    metadata = json.loads(environment.read_text(encoding="utf-8"))
    zone = gce_metadata("zone")
    hardware = {
        "machineType": gce_metadata("machine-type"),
        "zone": zone,
        "region": zone.rpartition("-")[0] if zone else None,
        "postgresqlWalDiskType": os.environ.get("REFERENCE_WAL_DISK_TYPE") or None,
        "postgresqlWalProvisionedIops": os.environ.get("REFERENCE_WAL_IOPS") or None,
        "postgresqlWalProvisionedThroughputMiBps": (
            os.environ.get("REFERENCE_WAL_THROUGHPUT_MIBPS") or None
        ),
    }
    metadata["environment"] = "reference-linux"
    metadata["hardware"] = hardware
    environment.write_text(json.dumps(metadata, indent=2) + "\n", encoding="utf-8")

    with (output / "system.txt").open("w", encoding="utf-8") as system:
        for key, value in hardware.items():
            system.write(f"{key}={value if value is not None else 'unknown'}\n")
        for key in ("jmhSettings", "jvmArguments", "maxJavaHeapBytes", "jfr"):
            if key in metadata:
                system.write(f"{key}={json.dumps(metadata[key])}\n")
        system.flush()
        for command in (
            ["lscpu"],
            ["free", "-h"],
            ["lsblk", "-o", "NAME,SIZE,ROTA,TYPE,MODEL,FSTYPE,MOUNTPOINTS"],
            ["findmnt", "-T", str(Path.cwd())],
            ["uptime"],
        ):
            subprocess.run(command, stdout=system, check=True)


if __name__ == "__main__":
    main(Path(sys.argv[1]))
