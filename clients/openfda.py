"""Client for the openFDA NDC directory.

Two paths:
  * API paging: fine for samples and small filtered pulls. `skip` stops at 25,000,
    and without a key the limit is 240 requests a minute and 1,000 a day.
  * Bulk file: the only way to get the whole directory (about 139,000 products).
Raw responses are saved as received so a run can be replayed offline.
"""
from __future__ import annotations

import argparse
import json
import time
import zipfile
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import requests

API = "https://api.fda.gov/drug/ndc.json"
MANIFEST = "https://api.fda.gov/download.json"
MAX_SKIP = 25_000
RETRY_STATUS = {429, 500, 502, 503, 504}


class OpenFDAClient:
    def __init__(self, session: Any = None, min_interval: float = 0.3,
                 max_retries: int = 5, sleep: Any = time.sleep) -> None:
        self.session = session or requests.Session()
        self.min_interval = min_interval  # 0.3s keeps under 240 requests a minute
        self.max_retries = max_retries
        self.sleep = sleep
        self._last = 0.0

    def get(self, url: str, params: dict[str, Any] | None = None) -> Any:
        for attempt in range(self.max_retries + 1):
            wait = self.min_interval - (time.monotonic() - self._last)
            if wait > 0:
                self.sleep(wait)
            self._last = time.monotonic()
            resp = self.session.get(url, params=params, timeout=120)
            if resp.status_code not in RETRY_STATUS:
                resp.raise_for_status()
                return resp
            if attempt == self.max_retries:
                resp.raise_for_status()
            self.sleep(float(resp.headers.get("Retry-After") or 2**attempt))
        raise RuntimeError("unreachable")

    def pages(self, search: str | None = None, limit: int = 1000) -> Iterator[dict[str, Any]]:
        skip = 0
        while skip <= MAX_SKIP:
            params: dict[str, Any] = {"limit": limit, "skip": skip}
            if search:
                params["search"] = search
            body = self.get(API, params).json()
            yield body
            skip += limit
            if skip >= body["meta"]["results"]["total"]:
                return

    def bulk(self, out_dir: Path) -> list[Path]:
        out_dir.mkdir(parents=True, exist_ok=True)
        parts = self.get(MANIFEST).json()["results"]["drug"]["ndc"]["partitions"]
        files = []
        for i, part in enumerate(parts):
            path = out_dir / f"ndc_bulk_{i}.json.zip"
            path.write_bytes(self.get(part["file"]).content)
            files.append(path)
        return files


def to_ndc11(package_ndc: str | None) -> str | None:
    """Convert a hyphenated package code (4-4-2, 5-3-2, 5-4-1) to 11 digits (5-4-2)."""
    if not package_ndc:
        return None
    parts = package_ndc.strip().split("-")
    if len(parts) != 3 or not all(p.isdigit() for p in parts):
        return None
    labeler, product, package = parts
    if len(labeler) > 5 or len(product) > 4 or len(package) > 2:
        return None
    return labeler.zfill(5) + product.zfill(4) + package.zfill(2)


def flatten(bulk_files: list[Path], out: Path) -> int:
    """One JSON line per package: ndc11, names, labeler. Lower ndc11 ties keep the first."""
    rows: dict[str, dict[str, Any]] = {}
    for path in bulk_files:
        with zipfile.ZipFile(path) as z:
            for member in z.namelist():
                for product in json.loads(z.read(member))["results"]:
                    for pkg in product.get("packaging") or []:
                        code = to_ndc11(pkg.get("package_ndc"))
                        if code and code not in rows:
                            rows[code] = {
                                "ndc11": code,
                                "brand_name": product.get("brand_name"),
                                "generic_name": product.get("generic_name"),
                                "labeler_name": product.get("labeler_name"),
                                "product_type": product.get("product_type"),
                                "dosage_form": product.get("dosage_form"),
                            }
    with out.open("w") as fh:
        for code in sorted(rows):
            fh.write(json.dumps(rows[code]) + "\n")
    return len(rows)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("mode", choices=["sample", "bulk"])
    ap.add_argument("--out", type=Path, default=Path("data/raw/openfda"))
    args = ap.parse_args()
    client = OpenFDAClient()
    args.out.mkdir(parents=True, exist_ok=True)
    if args.mode == "sample":
        first = next(client.pages(limit=100))
        (args.out / "sample_page.json").write_text(json.dumps(first))
        print("saved 1 page")
    else:
        files = client.bulk(args.out)
        n = flatten(files, args.out / "ndc_packages.jsonl")
        print(f"{n:,} package codes")


if __name__ == "__main__":
    main()
