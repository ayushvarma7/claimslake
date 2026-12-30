"""Upload drops and reference files to the volume with the Databricks CLI.

Usage: python scripts/upload.py --volume /Volumes/workspace/claimslake_dev_bronze/files
The answer key is never uploaded.
"""
import argparse
import subprocess
from pathlib import Path


def cp(src: Path, dest: str, recursive: bool = False) -> None:
    cmd = ["databricks", "fs", "cp", str(src), f"dbfs:{dest}", "--overwrite"]
    subprocess.run(cmd + (["--recursive"] if recursive else []), check=True)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--volume", required=True)
    ap.add_argument("--drops", type=Path, default=Path("data/drops"))
    args = ap.parse_args()
    cp(args.drops / "landing", f"{args.volume}/landing", recursive=True)
    subprocess.run(["databricks", "fs", "mkdir", f"dbfs:{args.volume}/reference"], check=True)
    cp(Path("data/raw/openfda/ndc_packages.jsonl"), f"{args.volume}/reference/ndc_packages.jsonl")
    cp(Path("data/raw/icd10cm_codes_2023.txt"),
       f"{args.volume}/reference/icd10cm_codes_2023.txt")


if __name__ == "__main__":
    main()
