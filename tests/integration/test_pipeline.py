"""Invented fixture through the whole local pipeline, plus the drills as assertions."""
import json
import shutil
from datetime import date
from pathlib import Path

import pytest

from claimslake import local
from claimslake.quality.landing import check_landing
from generator.generate import generate, load_config
from scripts.score_defects import score
from tests.fixtures.make_raw import make_raw

ARRIVAL = ("arrival_week", "days_late")


@pytest.fixture(scope="module")
def built(spark, tmp_path_factory):
    root = tmp_path_factory.mktemp("e2e")
    make_raw(root / "raw", benes=20, claims=150)
    generate(root / "raw", root / "drops",
             load_config(Path("generator/config.yaml"), seed=1))
    info = local.run(spark, root / "drops" / "landing", root / "wh", root / "raw")
    assert info["gate_passed"]
    return root


def test_totals_and_defects(spark, built):
    result = score(spark, built / "wh", built / "drops")
    assert all(t["difference"] == "0.00" for t in result["totals"].values())
    for name, d in result["defects"].items():
        assert d["precision"] in (1.0, None) and d["recall"] in (1.0, None), name


def test_referential_integrity_and_scd2(spark, built):
    checks = local.read(spark, built / "wh", "ops", "reconciliation")
    assert checks.filter("NOT passed").count() == 0
    cov = local.read(spark, built / "wh", "silver", "member_coverage")
    cov.createOrReplaceTempView("cov")
    overlaps = spark.sql("""SELECT count(*) FROM cov a JOIN cov b ON a.member_id = b.member_id
        AND a.valid_from < b.valid_from AND b.valid_from <= a.valid_to""").first()[0]
    assert overlaps == 0


def test_rerun_redelivery_and_full_refresh_do_not_change_gold(spark, built):
    landing, wh = built / "drops" / "landing", built / "wh"
    before = local.gold_hash(spark, wh)
    bronze = local.read(spark, wh, "bronze", "claims_institutional_raw").count()

    local.run(spark, landing, wh, built / "raw")
    assert local.read(spark, wh, "bronze", "claims_institutional_raw").count() == bronze
    assert local.gold_hash(spark, wh) == before

    source = sorted((landing / "outpatient").glob("2022-*/outpatient_*.txt"))[0]
    later = landing / "outpatient" / "2023-06-05"
    later.mkdir()
    shutil.copy(source, later / source.name)
    control = json.loads((source.parent / f"{source.name}.control.json").read_text())
    control["arrival_week"] = "2023-06-05"
    (later / f"{source.name}.control.json").write_text(json.dumps(control))
    assert local.run(spark, landing, wh, built / "raw")["gate_passed"]
    assert local.gold_hash(spark, wh) == before

    local.run(spark, landing, built / "scratch", built / "raw")
    assert local.gold_hash(spark, built / "scratch") == before


def test_bad_control_total_blocks_publish(spark, built):
    landing, wh = built / "drops" / "landing", built / "wh"
    before = local.gold_hash(spark, wh)
    path = sorted(landing.glob("inpatient/*/*.control.json"))[0]
    original = path.read_text()
    control = json.loads(original)
    control["paid_sum"] = "1.00"
    path.write_text(json.dumps(control))
    try:
        assert not local.run(spark, landing, wh, built / "raw")["gate_passed"]
        assert local.gold_hash(spark, wh) == before
        failed = local.read(spark, wh, "ops", "reconciliation").filter("NOT passed").collect()
        assert [f.check_name for f in failed] == ["paid_sum"]
    finally:
        path.write_text(original)


def test_withheld_file_is_reported(built, tmp_path):
    landing = tmp_path / "landing"
    shutil.copytree(built / "drops" / "landing", landing)
    assert check_landing(landing)["missing"] == []
    victim = sorted((landing / "pde").glob("2022-0*/pde_*.txt"))[0]
    victim.unlink()
    (victim.parent / f"{victim.name}.control.json").unlink()
    missing = check_landing(landing, as_of=date(2023, 4, 1))["missing"]
    assert missing == [f"pde/{victim.name}"]
