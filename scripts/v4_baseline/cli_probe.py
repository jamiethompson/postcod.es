"""Opt-in, process-local V3 timing; never imported by the production CLI."""
from __future__ import annotations

import functools
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sys
import time


def timed(function, label, destination):
    @functools.wraps(function)
    def wrapper(*args, **kwargs):
        start, cpu = time.perf_counter_ns(), time.process_time_ns()
        started_at = datetime.now(timezone.utc).isoformat()
        status, result = "failed", None
        try:
            result = function(*args, **kwargs)
            status = "ok"
            return result
        finally:
            sample = {"node": label, "status": status,
                      "started_at_utc": started_at,
                      "wall_ns": time.perf_counter_ns() - start,
                      "cpu_ns": time.process_time_ns() - cpu}
            if isinstance(result, dict):
                sample["counts"] = result
            with destination.open("a", encoding="utf-8") as output:
                output.write(json.dumps(sample, sort_keys=True) + "\n")
    return wrapper


def install(destination):
    import psycopg
    import pipeline.build.workflows as build
    import pipeline.ingest.workflows as ingest

    for name in sorted(vars(build)):
        if name.startswith(("_pass_", "_populate_stage_")) and name != "_pass_handler":
            setattr(build, name, timed(getattr(build, name), name, destination))
    ingest.ingest_source = timed(ingest.ingest_source, "ingest_source", destination)
    build.verify_build = timed(build.verify_build, "verify_build", destination)
    psycopg.Connection.commit = timed(psycopg.Connection.commit, "commit", destination)


if __name__ == "__main__":
    install(Path(os.environ["V3_BASELINE_TIMINGS"]))
    from pipeline.cli import main
    sys.exit(main())
