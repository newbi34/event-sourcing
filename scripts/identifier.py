import json
from pathlib import Path

for folder in sorted(Path("results/experiments").iterdir()):
    metadata = folder / "environment.json"
    if metadata.exists():
        data = json.loads(metadata.read_text())
        suites = sorted({case.split("-")[0] for case in data["cases"]})
        print(folder.name, "->", ", ".join(suites), data["mode"])
    else:
        print(folder.name, "-> Incomplete setup")