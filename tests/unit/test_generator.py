import csv
from collections import Counter
from pathlib import Path

import pytest

from generator.generate import generate, load_config, tree_checksum
from tests.fixtures.make_raw import make_raw


@pytest.fixture(scope="module")
def raw(tmp_path_factory):
    out = tmp_path_factory.mktemp("raw")
    make_raw(out)
    return out


def cfg(seed=42):
    return load_config(Path("generator/config.yaml"), seed=seed)


def test_same_seed_identical_other_seed_differs(raw, tmp_path):
    generate(raw, tmp_path / "a", cfg())
    generate(raw, tmp_path / "b", cfg())
    generate(raw, tmp_path / "c", cfg(seed=43))
    assert tree_checksum(tmp_path / "a") == tree_checksum(tmp_path / "b")
    assert tree_checksum(tmp_path / "a") != tree_checksum(tmp_path / "c")


def test_answer_key_matches_rates(raw, tmp_path):
    summary = generate(raw, tmp_path / "a", cfg())
    rates = cfg()["rates"]
    for _source, got in summary["injected"].items():
        rows = got["rows_before_defects"]
        assert got["negative_charge"] == round(rows * rates["negative_charge"])
        assert got["conflicting_key"] == 2 * round(rows * rates["conflicting_key"])
        assert got["malformed_date"] + got["malformed_field_count"] == round(
            rows * rates["malformed"])
    with (tmp_path / "a" / "answer_key" / "defects.csv").open() as fh:
        counted = Counter(r["source"] for r in csv.DictReader(fh))
    assert set(counted) == {"inpatient", "outpatient", "pde"}


def test_answer_key_is_outside_landing(raw, tmp_path):
    generate(raw, tmp_path / "a", cfg())
    assert not list((tmp_path / "a" / "landing").rglob("defects.csv"))
