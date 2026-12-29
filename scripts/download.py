"""Download the public source files into data/raw (ignored by git).

Links were read from the CMS collection page on 2026-12-29. No login is needed.
"""
from __future__ import annotations

import sys
import zipfile
from pathlib import Path

import requests

RAW = Path("data/raw")
CMS = "https://data.cms.gov/sites/default/files/2023-04"

BENEFICIARY = {
    2015: "d5da04d5-61c8-4174-be11-02d0f58217e7",
    2016: "c401e869-f85e-4c57-a9ae-fa7b982593d6",
    2017: "b70edfc5-cd50-4983-9837-b5ece38d400f",
    2018: "bf7aac0e-3ba3-4e7e-9463-073316a17d8a",
    2019: "7f65254b-174e-4460-aa49-6759ea8397af",
    2020: "74b86018-5148-45bb-87f7-c551eda070d8",
    2021: "98832739-88bd-4243-87fe-ee12b8542baf",
    2022: "831cfb41-3a7a-4ce0-b02f-04d27df56b31",
    2023: "18fe0f5d-4126-432f-b12b-2569db9bdefa",
    2024: "402c0430-aab0-47f9-ab51-4274e30d2f79",
    2025: "428fe76b-964d-48ca-b310-86f246fac829",
}

FILES: dict[str, str] = {
    **{f"beneficiary_{y}.csv": f"{CMS}/{g}/beneficiary_{y}.csv" for y, g in BENEFICIARY.items()},
    "inpatient.csv": f"{CMS}/67157de9-d962-4af0-bf0e-3578b3afec58/inpatient.csv",
    "Outpatient.zip": f"{CMS}/c3d8a962-c6b8-4a59-adb5-f0495cc81fda/Outpatient.zip",
    "pde.csv": f"{CMS}/a3969dcf-0799-49fe-8380-9eef788d5ac4/pde.csv",
    "icd10_2023.zip": (
        "https://www.cms.gov/files/zip/"
        "2023-code-descriptions-tabular-order-updated-01/11/2023.zip"
    ),
}


def fetch(url: str, dest: Path) -> None:
    if dest.exists():
        print(f"have {dest}")
        return
    part = dest.with_suffix(dest.suffix + ".part")
    with requests.get(url, stream=True, timeout=300) as r:
        r.raise_for_status()
        with part.open("wb") as fh:
            for chunk in r.iter_content(1 << 20):
                fh.write(chunk)
    part.rename(dest)
    print(f"got  {dest} ({dest.stat().st_size:,} bytes)")


def main() -> int:
    RAW.mkdir(parents=True, exist_ok=True)
    failed = []
    for name, url in FILES.items():
        try:
            fetch(url, RAW / name)
        except requests.RequestException as exc:
            failed.append((name, str(exc)))
    for name in ("Outpatient.zip", "icd10_2023.zip"):
        path = RAW / name
        if path.exists():
            with zipfile.ZipFile(path) as z:
                for member in z.namelist():
                    base = Path(member).name
                    if base and base.lower().endswith((".csv", ".txt")):
                        (RAW / base).write_bytes(z.read(member))
            path.unlink() if name == "Outpatient.zip" else None
    for name, err in failed:
        print(f"FAILED {name}: {err}", file=sys.stderr)
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
