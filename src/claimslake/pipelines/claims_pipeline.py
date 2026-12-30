# Databricks notebook source
"""Lakeflow declarative pipeline: thin wrappers around the tested transforms.

Silver and gold are materialized views. The current claim version is computed with a window
rather than AUTO CDC because a later delivery can prove an earlier version conflicting, and
an applied change cannot be taken back (see docs/decision-log.md).
Gold here is the candidate set; the publish_gate task copies it to the published schema.
"""
import sys

import dlt
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.getActiveSession()
assert spark is not None

sys.path.append(str(spark.conf.get("claimslake.src")))

from claimslake import model  # noqa: E402
from claimslake.ingest import autoloader  # noqa: E402

LANDING = spark.conf.get("claimslake.landing")
BRONZE = spark.conf.get("claimslake.bronze_schema")
SILVER = spark.conf.get("claimslake.silver_schema")
CANDIDATE = spark.conf.get("claimslake.candidate_schema")
REFERENCE = spark.conf.get("claimslake.reference_path")


def bronze_table(name, pattern):
    @dlt.table(name=f"{BRONZE}.{name}", comment="Raw text exactly as received, append only")
    def _table():
        return autoloader.stream(spark, LANDING, pattern)


for _name, _pattern in autoloader.PATTERNS.items():
    bronze_table(_name, _pattern)


def members():
    return dlt.read(f"{SILVER}.beneficiary").select(F.col("BENE_ID").alias("member_id"))


@dlt.table(name=f"{SILVER}.beneficiary_records")
def beneficiary_records():
    return model.beneficiary_records(dlt.read(f"{BRONZE}.beneficiary_raw"))


@dlt.table(name=f"{SILVER}.beneficiary")
def beneficiary():
    return model.beneficiaries(dlt.read(f"{SILVER}.beneficiary_records"))


@dlt.table(name=f"{SILVER}.records_institutional")
@dlt.expect("has_claim_id", "claim_id IS NOT NULL")
def records_institutional():
    return model.institutional_records(dlt.read(f"{BRONZE}.claims_institutional_raw"),
                                       members())


@dlt.table(name=f"{SILVER}.records_pde")
@dlt.expect("has_claim_id", "claim_id IS NOT NULL")
def records_pde():
    return model.pde_records(dlt.read(f"{BRONZE}.pde_raw"), members())


def silver_frames():
    return model.silver(dlt.read(f"{SILVER}.records_institutional"),
                        dlt.read(f"{SILVER}.records_pde"),
                        dlt.read(f"{SILVER}.beneficiary_records"))


SILVER_TABLES = ["claim_version", "claim_header", "claim_line", "drug_event", "member_month",
                 "member_coverage", "quarantine"]


def silver_table(name):
    expectations = ({"one_claim_id": "claim_id IS NOT NULL", "paid_present": "paid IS NOT NULL"}
                    if name == "claim_header" else {})

    @dlt.table(name=f"{SILVER}.{name}")
    @dlt.expect_all_or_fail(expectations)
    def _table():
        return silver_frames()[name]


for _name in SILVER_TABLES:
    silver_table(_name)


def reference():
    ndc = spark.read.schema(
        "ndc11 string, brand_name string, generic_name string, labeler_name string, "
        "dosage_form string").json(f"{REFERENCE}/ndc_packages.jsonl")
    icd = spark.read.text(f"{REFERENCE}/icd10cm_codes_2023.txt").select(
        F.regexp_extract("value", r"^(\S+)\s+(.*)$", 1).alias("diagnosis_code"),
        F.regexp_extract("value", r"^(\S+)\s+(.*)$", 2).alias("description"))
    return ndc, icd


def gold_table(name):
    @dlt.table(name=f"{CANDIDATE}.{name}")
    def _table():
        silver = {n: dlt.read(f"{SILVER}.{n}") for n in SILVER_TABLES}
        return model.gold_tables(silver, dlt.read(f"{SILVER}.beneficiary"), *reference())[name]


for _name in ["dim_member", "dim_date", "dim_diagnosis", "dim_drug", "dim_provider",
              "fct_claim", "fct_claim_line", "fct_drug_event", "fct_member_month",
              "fct_claim_change"]:
    gold_table(_name)
