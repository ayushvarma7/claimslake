import json
import sys
from datetime import date
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
from backfill import plan, redeliver  # noqa: E402


def make(landing: Path, week: str) -> None:
    folder = landing / "pde" / week
    folder.mkdir(parents=True)
    name = f"pde_{week}.txt"
    (folder / name).write_text("a|b\n")
    (folder / f"{name}.control.json").write_text(json.dumps(
        {"source": "pde", "file_name": name, "process_week": week, "arrival_week": week}))


def test_only_the_range_is_redelivered_once(tmp_path: Path) -> None:
    for week in ("2022-03-07", "2022-03-14", "2022-04-04"):
        make(tmp_path, week)
    selected = plan(tmp_path, date(2022, 3, 1), date(2022, 3, 31))
    assert [p.parent.name for p in selected] == ["2022-03-07", "2022-03-14"]
    written = redeliver(tmp_path, selected, date(2023, 6, 5))
    assert len(written) == 2
    assert len(plan(tmp_path, date(2022, 3, 1), date(2022, 3, 31))) == 2
    with pytest.raises(SystemExit):
        redeliver(tmp_path, selected, date(2023, 6, 5))
