"""Profile the raw files and compare with the figures recorded in the build prompt.

Writes results/profile.json. Differences are reported, never adjusted away.
"""
from __future__ import annotations

import json
import subprocess
from datetime import date
from pathlib import Path
from typing import Any

import pandas as pd

RAW = Path("data/raw")

EXPECTED = {
    "beneficiary_rows": 86917, "beneficiary_people": 10000, "beneficiary_people_2022": 8671,
    "inpatient_lines": 58066, "inpatient_claims": 20867,
    "outpatient_lines": 575092, "outpatient_claims": 402653,
    "pde_rows": 515520, "inpatient_proc_weeks": 417,
}


def read(name: str, cols: list[str]) -> pd.DataFrame:
    return pd.read_csv(RAW / name, sep="|", usecols=cols, dtype=str)


def main() -> None:
    got: dict[str, Any] = {}
    benes = pd.concat(
        read(f"beneficiary_{y}.csv", ["BENE_ID", "BENE_ENROLLMT_REF_YR"]) for y in range(2015, 2026)
    )
    got["beneficiary_rows"] = len(benes)
    got["beneficiary_people"] = benes.BENE_ID.nunique()
    got["beneficiary_people_2022"] = benes[benes.BENE_ENROLLMT_REF_YR == "2022"].BENE_ID.nunique()

    icd_file = next(RAW.glob("icd10cm_codes_2023.txt"), None)
    icd = set()
    if icd_file:
        icd = {line.split(maxsplit=1)[0] for line in icd_file.read_text().splitlines() if line}

    for kind in ("inpatient", "outpatient"):
        df = read(f"{kind}.csv", ["CLM_ID", "CLM_PMT_AMT", "PRNCPAL_DGNS_CD", "CLM_FREQ_CD",
                                  "NCH_WKLY_PROC_DT"])
        got[f"{kind}_lines"] = len(df)
        got[f"{kind}_claims"] = df.CLM_ID.nunique()
        got[f"{kind}_proc_weeks"] = df.NCH_WKLY_PROC_DT.nunique()
        got[f"{kind}_freq_codes"] = sorted(df.CLM_FREQ_CD.dropna().unique().tolist())
        amounts = df.groupby("CLM_ID").CLM_PMT_AMT.nunique()
        got[f"{kind}_header_values_per_claim_max"] = int(amounts.max())
        paid = pd.to_numeric(df.CLM_PMT_AMT)
        got[f"{kind}_paid_summed_over_lines"] = round(float(paid.sum()), 2)
        once = paid[~df.CLM_ID.duplicated()]
        got[f"{kind}_paid_one_per_claim"] = round(float(once.sum()), 2)
        if icd:
            matched = df.PRNCPAL_DGNS_CD.isin(icd)
            got[f"{kind}_icd_line_match_rate"] = round(float(matched.mean()), 4)

    pde = read("pde.csv", ["PDE_ID", "PROD_SRVC_ID"])
    got["pde_rows"] = len(pde)
    ndc_path = RAW / "openfda" / "ndc_packages.jsonl"
    if ndc_path.exists():
        codes = {json.loads(line)["ndc11"] for line in ndc_path.open()}
        got["ndc_package_codes"] = len(codes)
        got["pde_ndc_row_match_rate"] = round(float(pde.PROD_SRVC_ID.isin(codes).mean()), 4)

    diffs = {k: {"expected": v, "got": got.get(k)} for k, v in EXPECTED.items() if got.get(k) != v}
    commit = subprocess.run(["git", "rev-parse", "--short", "HEAD"], capture_output=True, text=True)
    out = {"date": date.today().isoformat(), "commit": commit.stdout.strip() or "uncommitted",
           "sizes_bytes": {p.name: p.stat().st_size for p in sorted(RAW.glob("*.csv"))},
           "values": got, "differences_from_prompt": diffs}
    Path("results").mkdir(exist_ok=True)
    Path("results/profile.json").write_text(json.dumps(out, indent=2) + "\n")
    print(json.dumps({"values": got, "differences": diffs}, indent=1))


if __name__ == "__main__":
    main()
