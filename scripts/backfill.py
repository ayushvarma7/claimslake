"""Redeliver every file of a process-week range as a new delivery, so it is reprocessed.

Bronze is append only and silver and gold are recomputed from it, so redelivering is safe: rows
already accepted are counted as duplicates and gold does not change unless a file's content did.

Usage (dry run unless --apply):
  python scripts/backfill.py --from 2022-03-07 --to 2022-03-28 --as-week 2023-06-05 --apply
Then upload the landing folder again and run the job.
"""
from __future__ import annotations

import argparse
import json
import shutil
from datetime import date
from pathlib import Path


def plan(landing: Path, start: date, end: date) -> list[Path]:
    """Control files of the latest delivery of each file whose process week is in the range."""
    latest: dict[tuple[str, str], Path] = {}
    for path in sorted(landing.glob("*/*/*.control.json"), key=lambda p: p.parent.name):
        control = json.loads(path.read_text())
        if start <= date.fromisoformat(control["process_week"]) <= end:
            latest[(control["source"], control["file_name"])] = path
    return sorted(latest.values())


def redeliver(landing: Path, controls: list[Path], as_week: date) -> list[str]:
    written = []
    for path in controls:
        control = json.loads(path.read_text())
        data = path.with_name(control["file_name"])
        target = landing / control["source"] / as_week.isoformat()
        if (target / data.name).exists():
            raise SystemExit(f"{target / data.name} already exists; choose another --as-week")
        target.mkdir(parents=True, exist_ok=True)
        shutil.copy(data, target / data.name)
        control["arrival_week"] = as_week.isoformat()
        (target / path.name).write_text(json.dumps(control, indent=1))
        written.append(f"{control['source']}/{as_week}/{data.name}")
    return written


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--landing", type=Path, default=Path("data/drops/landing"))
    ap.add_argument("--from", dest="start", type=date.fromisoformat, required=True)
    ap.add_argument("--to", dest="end", type=date.fromisoformat, required=True)
    ap.add_argument("--as-week", type=date.fromisoformat, required=True)
    ap.add_argument("--apply", action="store_true")
    args = ap.parse_args()
    controls = plan(args.landing, args.start, args.end)
    if not args.apply:
        print(f"{len(controls)} files would be redelivered (dry run)")
        return
    print("\n".join(redeliver(args.landing, controls, args.as_week)))


if __name__ == "__main__":
    main()
