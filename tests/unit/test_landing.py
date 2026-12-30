import hashlib
import json
from datetime import date
from pathlib import Path

from claimslake.quality.landing import check_landing


def delivery(landing: Path, with_data: bool) -> None:
    folder = landing / "pde" / "2023-01-02"
    folder.mkdir(parents=True)
    body = b"a|b\n"
    control = {"source": "pde", "file_name": "f.txt", "arrival_week": "2023-01-02",
               "sha256": hashlib.sha256(body).hexdigest()}
    (folder / "f.txt.control.json").write_text(json.dumps(control))
    if with_data:
        (folder / "f.txt").write_bytes(body)
    (landing / "_schedule").mkdir()
    (landing / "_schedule" / "expected_files.json").write_text(
        json.dumps([{"source": "pde", "file_name": "f.txt", "process_week": "2023-01-02"}]))


def test_control_without_data_file_is_reported(tmp_path: Path) -> None:
    delivery(tmp_path, with_data=False)
    result = check_landing(tmp_path, as_of=date(2023, 1, 9))
    assert result["no_data"] == ["pde/2023-01-02/f.txt"]


def test_complete_delivery_has_no_problems(tmp_path: Path) -> None:
    delivery(tmp_path, with_data=True)
    assert not any(check_landing(tmp_path, as_of=date(2023, 1, 9)).values())
