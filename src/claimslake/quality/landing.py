"""Check the landing area before the pipeline runs: schedule, control files, checksums."""
from __future__ import annotations

import hashlib
import json
from datetime import date, timedelta
from pathlib import Path
from typing import Any


def read_controls(landing: Path) -> list[dict[str, Any]]:
    return [json.loads(p.read_text()) for p in sorted(landing.glob("*/*/*.control.json"))]


def check_landing(landing: Path, as_of: date | None = None,
                  grace_weeks: int = 3) -> dict[str, list[str]]:
    """Missing (overdue against the schedule), corrupt, unannounced and absent data files."""
    controls = read_controls(landing)
    schedule = json.loads((landing / "_schedule" / "expected_files.json").read_text())
    arrived = {(c["source"], c["file_name"]) for c in controls}
    # Today, not the newest arrival: a sender that stops sending must still become overdue.
    as_of = as_of or date.today()
    missing = [
        f"{s['source']}/{s['file_name']}" for s in schedule
        if (s["source"], s["file_name"]) not in arrived
        and date.fromisoformat(s["process_week"]) + timedelta(weeks=grace_weeks) < as_of
    ]
    corrupt, orphan = [], []
    for data in sorted(landing.glob("*/*/*.txt")):
        control = data.parent / f"{data.name}.control.json"
        name = str(data.relative_to(landing))
        if not control.exists():
            orphan.append(name)
        elif hashlib.sha256(data.read_bytes()).hexdigest() != json.loads(
                control.read_text())["sha256"]:
            corrupt.append(name)
    no_data = [
        str(c.relative_to(landing)).removesuffix(".control.json")
        for c in sorted(landing.glob("*/*/*.control.json"))
        if not c.with_name(c.name.removesuffix(".control.json")).exists()
    ]
    return {"missing": missing, "corrupt": corrupt, "no_control": orphan, "no_data": no_data}
