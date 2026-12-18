"""Export only baseline receipts; never copy the private cluster or source tree."""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import re
import sys

from run import dump


def sanitize(text, replacements):
    # Operate on decoded strings: matching against serialized JSON would consume
    # the escape before its closing quote and invalidate the containing document.
    text = re.sub(r"USER_WRITABLE_DIRECTORY=.*? DATABASE_PATH=[^\"]+",
                  "USER_WRITABLE_DIRECTORY=<PROJ_USER_DATA> DATABASE_PATH=<PROJ_DATABASE>", text)
    for source, destination in sorted(replacements.items(), key=lambda item: -len(item[0])):
        text = text.replace(source, destination)
    if re.search(r"/(?:Users|private|tmp|opt|home|var)/", text):
        raise ValueError("Unredacted absolute path remains in evidence")
    return text


def sanitize_value(value, replacements):
    if isinstance(value, str):
        return sanitize(value, replacements)
    if isinstance(value, list):
        return [sanitize_value(item, replacements) for item in value]
    if isinstance(value, dict):
        result = {}
        for key, item in value.items():
            clean_key = sanitize(key, replacements)
            if clean_key in result:
                raise ValueError("Redaction would merge distinct JSON keys")
            result[clean_key] = sanitize_value(item, replacements)
        return result
    return value


def serialize_evidence(name, text, replacements):
    if name.endswith(".json"):
        return json.dumps(sanitize_value(json.loads(text), replacements), indent=2, sort_keys=True) + "\n"
    if name.endswith(".jsonl"):
        return "".join(json.dumps(sanitize_value(json.loads(line), replacements), sort_keys=True) + "\n"
                       for line in text.splitlines())
    return sanitize(text, replacements)


def export(lab, destination, repository, pg_bin):
    if (lab / "db/postmaster.pid").exists():
        raise ValueError("Stop the lab before exporting evidence")
    if not (lab / "summary.json").is_file():
        raise ValueError("A complete lab summary is required")
    destination.mkdir(parents=True, exist_ok=False)
    replacements = {str(lab.resolve()): "<LAB>", str(repository.resolve()): "<REPOSITORY>",
                    str(pg_bin.resolve()): "<PG_BIN>", str(Path(sys.prefix).resolve()): "<VENV>"}
    selected = ["environment.json", "summary.json", "migration-cases.json", "migration-copy.json", "repair-cases.json",
                "smoke-inputs.json", "cli-timings.json", "node-timings.json", "timing-summary.json", "commands.jsonl",
                "collision-first.stderr", "collision-rerun.stdout", "renamed-first.stdout", "renamed-second.stdout",
                "pristine-build.stderr", "geometry-build.stderr", "filter-build.stderr", "jsonb-receipt.json",
                "repair-0.patch", "repair-1.patch", "repair-2.patch", "repair-3.patch", "stop.stdout"]
    selected += [p.name for p in sorted(lab.glob("trial*-receipt.json"))]
    for name in selected:
        text = serialize_evidence(name, (lab / name).read_text(), replacements)
        (destination / name).write_text(text)
    dump(destination / "artifact-manifest.json", {
        "files": [{"path": p.name, "sha256": hashlib.sha256(p.read_bytes()).hexdigest(), "bytes": p.stat().st_size}
                  for p in sorted(destination.iterdir())],
        "harness_files": [{"path": str(p.relative_to(repository)), "sha256": hashlib.sha256(p.read_bytes()).hexdigest()}
                          for p in sorted((repository / "scripts/v4_baseline").glob("*.py"))]})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("lab", type=Path)
    parser.add_argument("destination", type=Path)
    parser.add_argument("--repository", type=Path, default=Path(__file__).resolve().parents[2])
    parser.add_argument("--pg-bin", type=Path, required=True)
    args = parser.parse_args()
    export(args.lab, args.destination, args.repository.resolve(), args.pg_bin)
