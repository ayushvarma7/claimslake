"""Build weekly claim drops with injected defects, control files and an answer key.

Every defect here is injected by this script; none of them exist in the CMS source.
The pipeline reads only <out>/landing. <out>/answer_key is for tests and scoring.
Same seed and inputs give byte-identical output.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import random
import shutil
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

import yaml

from claimslake.schema import BENEFICIARY, DATE_FORMAT, HISTORY_WEEK, SOURCES

CENT = Decimal("0.01")
MONTH_NAMES = "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split()


def parse_date(text: str) -> date:
    return datetime.strptime(text, DATE_FORMAT).date()


def fmt_date(d: date) -> str:
    return f"{d.day:02d}-{MONTH_NAMES[d.month - 1]}-{d.year}"


def money(x: Decimal) -> str:
    return str(x.quantize(CENT))


def monday(d: date) -> date:
    return d - timedelta(days=d.weekday())


@dataclass
class Version:
    """One version of one claim (or one drug event) as it will be sent."""

    source: str
    claim_id: str
    version: int
    rows: list[list[str]]
    paid: Decimal
    process: date
    defects: dict[int, str] = field(default_factory=dict)  # row index -> defect
    extra: list[tuple[str, list[str]]] = field(default_factory=list)  # (defect, added row)
    supplement_arrival: date | None = None


def read_source(raw: Path, source: str, fraction: float) -> list[Version]:
    cols = SOURCES[source]
    key = "PDE_ID" if source == "pde" else "CLM_ID"
    claims: dict[str, list[list[str]]] = defaultdict(list)
    with (raw / f"{source}.csv").open(newline="") as fh:
        reader = csv.reader(fh, delimiter="|")
        header = next(reader)
        pos = [header.index(c) if c in header else -1 for c in cols]
        kpos = header.index(key)
        for rec in reader:
            cid = rec[kpos]
            if fraction < 1.0:
                digest = hashlib.sha256(cid.encode()).digest()
                if int.from_bytes(digest[:4], "big") / 2**32 >= fraction:
                    continue
            claims[cid].append([rec[p] if p >= 0 else "" for p in pos])
    out = []
    for cid in sorted(claims):
        rows = claims[cid]
        if source == "pde":
            r = rows[0]
            paid = (Decimal(r[cols.index("CVRD_D_PLAN_PD_AMT")])
                    + Decimal(r[cols.index("NCVRD_PLAN_PD_AMT")]))
            process = parse_date(r[cols.index("PD_DT")] or r[cols.index("SRVC_DT")])
        else:
            for r in rows:
                r[cols.index("CLM_VERSION")] = "1"
                r[cols.index("CLM_FREQ_CD")] = "1"
                r[cols.index("CLM_STATUS")] = "P"
            paid = Decimal(rows[0][cols.index("CLM_PMT_AMT")])
            process = parse_date(rows[0][cols.index("NCH_WKLY_PROC_DT")])
        out.append(Version(source, cid, 1, rows, paid, process))
    return out


def adjust(versions: list[Version], rates: dict[str, float], rng: random.Random) -> list[Version]:
    """Add denials, replacements (frequency 7) and voids (frequency 8)."""
    cols = SOURCES["inpatient"]
    paid_i, status_i = cols.index("CLM_PMT_AMT"), cols.index("CLM_STATUS")
    changes: list[Version] = []
    for v in versions:
        if rng.random() < rates["denial"]:
            v.paid = Decimal("0")
            for r in v.rows:
                r[status_i], r[paid_i] = "D", "0.00"
        roll = rng.random()
        if roll >= rates["replacement"] + rates["void"]:
            continue
        freq = "7" if roll < rates["replacement"] else "8"
        process = v.process + timedelta(weeks=rng.randint(1, 4))
        if freq == "8":
            paid = Decimal("0")
        else:
            base = v.paid or Decimal(v.rows[0][cols.index("CLM_TOT_CHRG_AMT")])
            paid = (base * Decimal(rng.randint(50, 150)) / 100).quantize(CENT)
        rows = [list(r) for r in v.rows]
        for r in rows:
            r[cols.index("CLM_VERSION")] = "2"
            r[cols.index("CLM_FREQ_CD")] = freq
            r[status_i] = "P"
            r[paid_i] = money(paid)
            r[cols.index("NCH_WKLY_PROC_DT")] = fmt_date(process)
        changes.append(Version(v.source, v.claim_id, 2, rows, paid, process))
    return changes


def inject_row_defects(versions: list[Version], rates: dict[str, float], rng: random.Random,
                       source: str) -> None:
    cols = SOURCES[source]
    total = sum(len(v.rows) for v in versions)
    order = list(range(len(versions)))
    rng.shuffle(order)
    queue = iter(order)  # at most one injected defect per claim version
    pde = source == "pde"
    kinds = ["conflicting_key", "malformed", "unknown_beneficiary", "negative_charge"]
    if not pde:
        kinds.append("discharge_before_admission")
    charge = "TOT_RX_CST_AMT" if pde else "CLM_TOT_CHRG_AMT"
    for kind in kinds:
        for n in range(round(total * rates[kind])):
            v = versions[next(queue)]
            i = rng.randrange(len(v.rows))
            row = list(v.rows[i])
            if kind == "conflicting_key":
                col = "QTY_DSPNSD_NUM" if pde else "HCPCS_CD"
                row[cols.index(col)] = f"X{rng.randint(1000, 9999)}"
                v.extra.append((kind, row))
                v.defects[i] = kind  # the untouched original is unusable too
                continue
            if kind == "malformed":
                if n % 2 == 0:
                    row = row[:-2]  # truncated record
                    v.defects[i] = "malformed_field_count"
                else:
                    row[cols.index("SRVC_DT" if pde else "CLM_FROM_DT")] = "31-Feb-2022"
                    v.defects[i] = "malformed_date"
            elif kind == "unknown_beneficiary":
                row[cols.index("BENE_ID")] = f"-999{rng.randint(10**10, 10**11)}"
                v.defects[i] = kind
            elif kind == "negative_charge":
                current = Decimal(row[cols.index(charge)] or "1")
                row[cols.index(charge)] = money(-abs(current) - 1)
                v.defects[i] = kind
            else:
                start = parse_date(row[cols.index("CLM_FROM_DT")])
                early = fmt_date(start - timedelta(days=3))
                row[cols.index("CLM_THRU_DT")] = early
                if row[cols.index("NCH_BENE_DSCHRG_DT")]:
                    row[cols.index("NCH_BENE_DSCHRG_DT")] = early
                v.defects[i] = kind
            v.rows[i] = row
    clean = [(v, i) for v in versions if not v.defects for i in range(len(v.rows))]
    for v, i in rng.sample(clean, min(len(clean), round(total * rates["exact_duplicate"]))):
        v.extra.append(("exact_duplicate", list(v.rows[i])))


@dataclass
class Drop:
    source: str
    process_week: date
    arrival_week: date
    name: str
    header: list[str]
    lines: list[str] = field(default_factory=list)
    keys: list[tuple[str, int, list[str]]] = field(default_factory=list)


def readable_totals(source: str, header: list[str], lines: list[str]) -> tuple[int, Decimal]:
    """Control total definition: per (claim, version), the largest readable claim-level paid
    amount among records with the right field count. Truncated records contribute nothing."""
    pde = source == "pde"
    best: dict[tuple[str, str], Decimal] = {}
    for line in lines:
        values = line.split("|")
        if len(values) != len(header):
            continue
        rec = dict(zip(header, values, strict=True))
        key = (rec["PDE_ID"], "1") if pde else (rec["CLM_ID"], rec["CLM_VERSION"])
        try:
            paid = (Decimal(rec["CVRD_D_PLAN_PD_AMT"]) + Decimal(rec["NCVRD_PLAN_PD_AMT"])
                    if pde else Decimal(rec["CLM_PMT_AMT"]))
        except InvalidOperation:
            paid = Decimal("0")
        best[key] = max(paid, best.get(key, paid))
    return len({k[0] for k in best}), sum(best.values(), Decimal("0"))


def build_drops(source: str, versions: list[Version], cfg: dict[str, Any],
                rng: random.Random) -> list[Drop]:
    cutoff: date = cfg["history_before"]
    history = date.fromisoformat(HISTORY_WEEK)

    def week_of(d: date) -> date:
        return history if d < cutoff else monday(d)

    # Hold back some originals so their replacement or void arrives first.
    originals = {v.claim_id: v for v in versions if v.version == 1}
    for v in versions:
        if v.version != 2 or rng.random() >= cfg["rates"]["out_of_order"]:
            continue
        first = originals[v.claim_id]
        if week_of(first.process) != history and week_of(v.process) > week_of(first.process):
            first.supplement_arrival = week_of(v.process) + timedelta(weeks=4)

    header = SOURCES[source]
    drops: dict[tuple[date, bool], Drop] = {}
    for v in versions:
        week = week_of(v.process)
        supplement = v.supplement_arrival is not None
        key = (week, supplement)
        if key not in drops:
            suffix = "_supplement" if supplement else ""
            arrival = v.supplement_arrival if v.supplement_arrival else week
            drops[key] = Drop(source, week, arrival, f"{source}_{week}{suffix}.txt", header)
        drop = drops[key]
        if supplement:
            drop.arrival_week = max(drop.arrival_week, v.supplement_arrival or week)
        for i, row in enumerate(v.rows):
            line = "|".join(row)
            drop.lines.append(line)
            if i in v.defects:
                drop.keys.append((line, v.version, [v.claim_id, v.defects[i]]))
        for defect, row in v.extra:
            line = "|".join(row)
            drop.lines.append(line)
            drop.keys.append((line, v.version, [v.claim_id, defect]))
    return [drops[k] for k in sorted(drops)]


def sha(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def write_drop(landing: Path, drop: Drop, arrival: date) -> str:
    folder = landing / drop.source / arrival.isoformat()
    folder.mkdir(parents=True, exist_ok=True)
    body = "\n".join(["|".join(drop.header), *drop.lines]) + "\n"
    (folder / drop.name).write_text(body)
    claims, paid = readable_totals(drop.source, drop.header, drop.lines)
    control = {
        "file_name": drop.name, "source": drop.source,
        "process_week": drop.process_week.isoformat(), "arrival_week": arrival.isoformat(),
        "row_count": len(drop.lines), "distinct_claims": claims, "paid_sum": money(paid),
        "sha256": sha(body),
    }
    (folder / f"{drop.name}.control.json").write_text(json.dumps(control, indent=1) + "\n")
    return f"{drop.source}/{arrival.isoformat()}/{drop.name}"


def write_beneficiaries(raw: Path, landing: Path) -> set[str]:
    out = landing / "beneficiary"
    out.mkdir(parents=True, exist_ok=True)
    seen: set[str] = set()
    for path in sorted(raw.glob("beneficiary_*.csv")):
        with path.open(newline="") as fh, (out / path.name).open("w") as dest:
            reader = csv.DictReader(fh, delimiter="|")
            dest.write("|".join(BENEFICIARY) + "\n")
            for rec in reader:
                seen.add(rec["BENE_ID"])
                dest.write("|".join(rec.get(c, "") or "" for c in BENEFICIARY) + "\n")
    return seen


def generate(raw: Path, out: Path, cfg: dict[str, Any]) -> dict[str, Any]:
    if out.exists():
        shutil.rmtree(out)
    landing, key_dir = out / "landing", out / "answer_key"
    key_dir.mkdir(parents=True)
    write_beneficiaries(raw, landing)
    schedule: list[dict[str, str]] = []
    defects: list[list[str]] = []
    expected: dict[str, Any] = {}
    counts: dict[str, dict[str, int]] = {}
    all_drops: list[Drop] = []
    for source in SOURCES:
        rng = random.Random(f"{cfg['seed']}-{source}")
        versions = read_source(raw, source, cfg["sample_claim_fraction"])
        n_claims = len(versions)
        if source != "pde":
            versions = versions + adjust(versions, cfg["rates"], rng)
        source_rows = sum(len(v.rows) for v in versions)
        inject_row_defects(versions, cfg["rates"], rng, source)

        current: dict[str, Version] = {}
        for v in versions:
            if not v.defects and (v.claim_id not in current
                                  or v.version > current[v.claim_id].version):
                current[v.claim_id] = v
        expected[source] = {
            "current_claims": len(current),
            "net_paid": money(sum((v.paid for v in current.values()), Decimal("0"))),
        }
        by_kind: dict[str, int] = defaultdict(int)
        for v in versions:
            for kind in v.defects.values():
                by_kind[kind] += 1
            for kind, _ in v.extra:
                by_kind[kind] += 1
        counts[source] = {**by_kind, "claims": n_claims, "rows_before_defects": source_rows,
                          "replacements": sum(v.version == 2 and v.rows[0][4] == "7"
                                              for v in versions) if source != "pde" else 0,
                          "voids": sum(v.version == 2 and v.rows[0][4] == "8"
                                       for v in versions) if source != "pde" else 0}
        all_drops += build_drops(source, versions, cfg, rng)

    rng = random.Random(f"{cfg['seed']}-files")
    weekly = [d for d in all_drops if d.process_week.isoformat() != HISTORY_WEEK
              and not d.name.endswith("_supplement.txt")]
    late = rng.sample(weekly, round(len(weekly) * cfg["rates"]["late_file"]))
    for d in late:
        d.arrival_week = d.process_week + timedelta(weeks=rng.randint(1, 3))
    on_time = [d for d in weekly if d not in late]
    twice = rng.sample(on_time, min(cfg["delivered_twice_files"], len(on_time)))
    changed = rng.sample([d for d in on_time if d not in twice],
                         min(cfg["added_column_files"], len(on_time) - len(twice)))
    for d in changed:
        d.header = [*d.header, "PAYER_NOTE"]
        width = len(d.header) - 1
        d.lines = [f"{x}|note" if x.count("|") == width - 1 else x for x in d.lines]
        d.keys = [(f"{x}|note" if x.count("|") == width - 1 else x, ver, info)
                  for x, ver, info in d.keys]

    redelivered = []
    for d in all_drops:
        path = write_drop(landing, d, d.arrival_week)
        for line, version, (claim_id, kind) in d.keys:
            defects.append([d.source, path, sha(line), claim_id, str(version), kind])
        if not d.name.endswith("_supplement.txt"):
            schedule.append({"source": d.source, "file_name": d.name,
                             "process_week": d.process_week.isoformat()})
    for d in twice:
        redelivered.append(write_drop(landing, d, d.arrival_week + timedelta(weeks=1)))

    (landing / "_schedule").mkdir()
    (landing / "_schedule" / "expected_files.json").write_text(json.dumps(schedule, indent=0))
    with (key_dir / "defects.csv").open("w", newline="") as fh:
        w = csv.writer(fh, lineterminator="\n")
        w.writerow(["source", "path", "record_hash", "claim_id", "version", "defect"])
        w.writerows(defects)
    summary = {"seed": cfg["seed"], "sample_claim_fraction": cfg["sample_claim_fraction"],
               "expected": expected, "injected": counts, "files": len(all_drops),
               "late_files": len(late), "redelivered": redelivered,
               "added_column_files": [d.name for d in changed],
               "supplement_files": sum(d.name.endswith("_supplement.txt") for d in all_drops)}
    (key_dir / "expected.json").write_text(json.dumps(summary, indent=1) + "\n")
    return summary


def tree_checksum(folder: Path) -> str:
    h = hashlib.sha256()
    for p in sorted(folder.rglob("*")):
        if p.is_file():
            h.update(str(p.relative_to(folder)).encode())
            h.update(p.read_bytes())
    return h.hexdigest()


def load_config(path: Path, **overrides: Any) -> dict[str, Any]:
    cfg = yaml.safe_load(path.read_text())
    cfg.update({k: v for k, v in overrides.items() if v is not None})
    return cfg


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--raw", type=Path, default=Path("data/raw"))
    ap.add_argument("--out", type=Path, default=Path("data/drops"))
    ap.add_argument("--config", type=Path, default=Path("generator/config.yaml"))
    ap.add_argument("--seed", type=int)
    ap.add_argument("--fraction", type=float)
    args = ap.parse_args()
    cfg = load_config(args.config, seed=args.seed, sample_claim_fraction=args.fraction)
    print(json.dumps(generate(args.raw, args.out, cfg), indent=1))


if __name__ == "__main__":
    main()
