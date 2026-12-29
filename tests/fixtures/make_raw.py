"""Small hand-made source files in the CMS layout. Entirely invented values."""
from __future__ import annotations

import random
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

from claimslake.schema import BENEFICIARY, INSTITUTIONAL, PDE
from generator.generate import fmt_date


def make_raw(out: Path, benes: int = 40, claims: int = 600, seed: int = 7) -> None:
    rng = random.Random(seed)
    out.mkdir(parents=True, exist_ok=True)
    ids = [f"-{1000 + i}" for i in range(benes)]
    for year in (2021, 2022, 2023):
        lines = ["|".join(BENEFICIARY)]
        for n, bene in enumerate(ids):
            rec = {c: "" for c in BENEFICIARY}
            rec.update(BENE_ID=bene, BENE_ENROLLMT_REF_YR=str(year), STATE_CODE="05",
                       COUNTY_CD="100", ZIP_CD=f"{90000 + n}", BENE_BIRTH_DT="01-Jan-1950",
                       SEX_IDENT_CD="1", BENE_RACE_CD="1")
            for m in range(1, 13):
                rec[f"MDCR_ENTLMT_BUYIN_IND_{m:02d}"] = "3"
                plan = "Z0001" if (year + n) % 2 else "Z0002"
                rec[f"PTD_CNTRCT_ID_{m:02d}"] = plan if not (n % 5 == 0 and m == 6) else ""
                rec[f"PTD_PBP_ID_{m:02d}"] = "800"
            lines.append("|".join(rec.values()))
        (out / f"beneficiary_{year}.csv").write_text("\n".join(lines) + "\n")

    def day() -> date:
        return date(2021, 6, 1) + timedelta(days=rng.randrange(560))

    for kind in ("inpatient", "outpatient"):
        lines = ["|".join(INSTITUTIONAL)]
        for c in range(claims):
            start = day()
            end = start + timedelta(days=rng.randrange(5))
            paid = str(Decimal(rng.randrange(1000, 500000)) / 100)
            for ln in range(1, rng.randint(1, 3) + 1):
                rec = {k: "" for k in INSTITUTIONAL}
                rec.update(BENE_ID=rng.choice(ids), CLM_ID=f"-{kind[0]}{c:05d}",
                           CLM_LINE_NUM=str(ln), CLM_FROM_DT=fmt_date(start),
                           CLM_THRU_DT=fmt_date(end),
                           NCH_WKLY_PROC_DT=fmt_date(end + timedelta(days=4)),
                           PRVDR_NUM=f"0{rng.randrange(100, 105)}", PRNCPAL_DGNS_CD="Z3480",
                           CLM_PMT_AMT=paid, CLM_TOT_CHRG_AMT=paid, REV_CNTR="0001",
                           HCPCS_CD="99213")
                if kind == "inpatient":
                    rec.update(CLM_ADMSN_DT=fmt_date(start), NCH_BENE_DSCHRG_DT=fmt_date(end))
                else:
                    rec["REV_CNTR_TOT_CHRG_AMT"] = "10.00"
                if ln == 1:
                    bene = rec["BENE_ID"]
                rec["BENE_ID"] = bene
                lines.append("|".join(rec.values()))
        (out / f"{kind}.csv").write_text("\n".join(lines) + "\n")

    lines = ["|".join(PDE)]
    for c in range(claims):
        d = day()
        rec = {k: "" for k in PDE}
        rec.update(PDE_ID=f"-p{c:05d}", BENE_ID=rng.choice(ids), SRVC_DT=fmt_date(d),
                   PD_DT=fmt_date(d), PRSCRBR_ID="1", PROD_SRVC_ID="00000000001",
                   QTY_DSPNSD_NUM="30", DAYS_SUPLY_NUM="30", PTNT_PAY_AMT="1.00",
                   CVRD_D_PLAN_PD_AMT=str(Decimal(rng.randrange(100, 20000)) / 100),
                   NCVRD_PLAN_PD_AMT="0.00", TOT_RX_CST_AMT="250.00")
        lines.append("|".join(rec.values()))
    (out / "pde.csv").write_text("\n".join(lines) + "\n")
