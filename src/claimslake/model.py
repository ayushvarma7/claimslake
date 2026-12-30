"""Wire the pure transforms together: bronze DataFrames in, silver and gold out."""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from claimslake import schema
from claimslake.quality import rules
from claimslake.transforms import claims, coverage, gold
from claimslake.transforms.classify import classify, classify_beneficiaries, quarantine
from claimslake.transforms.parse import parse_records


def institutional_records(bronze: DataFrame, members: DataFrame) -> DataFrame:
    typed = rules.type_institutional(parse_records(bronze, schema.INSTITUTIONAL))
    return classify(typed, members, rules.institutional_rules())


def pde_records(bronze: DataFrame, members: DataFrame) -> DataFrame:
    typed = rules.type_pde(parse_records(bronze, schema.PDE))
    return classify(typed, members, rules.pde_rules())


def beneficiary_records(bronze: DataFrame) -> DataFrame:
    parsed = (parse_records(bronze, schema.BENEFICIARY)
              .withColumn("source", F.lit("beneficiary"))
              .withColumn("delivery", F.concat_ws("/", "source", "file_name")))
    return classify_beneficiaries(parsed)


def beneficiaries(records: DataFrame) -> DataFrame:
    return records.filter("disposition = 'ACCEPTED'").select(*schema.BENEFICIARY)


def silver(inst_records: DataFrame, drug_records: DataFrame,
           bene_records: DataFrame) -> dict[str, DataFrame]:
    bene = beneficiaries(bene_records)
    versions = claims.claim_version(inst_records)
    header = claims.claim_header(versions)
    months = coverage.member_month(bene)
    return {
        "claim_version": versions,
        "claim_header": header,
        "claim_line": claims.claim_line(inst_records, header),
        "drug_event": claims.drug_event(drug_records),
        "member_month": months,
        "member_coverage": coverage.member_coverage(months),
        "quarantine": quarantine(inst_records).unionByName(quarantine(drug_records))
        .unionByName(quarantine(bene_records)),
    }


def gold_tables(s: dict[str, DataFrame], bene: DataFrame, ndc: DataFrame,
                icd: DataFrame) -> dict[str, DataFrame]:
    members = coverage.dim_member(bene)
    claim = gold.fct_claim(s["claim_header"], members)
    drugs = gold.dim_drug(s["drug_event"], ndc)
    return {
        "dim_member": gold.with_unknown_member(members),
        "dim_date": gold.dim_date(ndc.sparkSession),
        "dim_diagnosis": gold.dim_diagnosis(claim, icd),
        "dim_drug": drugs,
        "dim_provider": gold.dim_provider(claim),
        "fct_claim": claim,
        "fct_claim_line": gold.fct_claim_line(s["claim_line"], claim),
        "fct_drug_event": gold.fct_drug_event(s["drug_event"], members, drugs),
        "fct_member_month": gold.fct_member_month(s["member_month"], members),
        "fct_claim_change": claims.claim_change(s["claim_version"]),
    }
