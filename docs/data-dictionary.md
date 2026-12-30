# Data dictionary

Defects, denials, replacements and voids are injected.

## Silver
| Table | Grain | Notes |
|---|---|---|
| records_institutional, records_pde | one received record | `disposition` ACCEPTED, QUARANTINED, DUPLICATE or SUPERSEDED; `reasons` |
| beneficiary_records | one beneficiary row received | same dispositions; `beneficiary` keeps the ACCEPTED rows |
| quarantine | rejected record x reason | `is_primary` counts each record once |
| claim_version | claim x version received | header values; `claim_status` PAID, DENIED, VOIDED |
| claim_header | claim | highest version (SCD1) |
| claim_line | current claim line | revenue center, HCPCS, line charge (outpatient only) |
| drug_event | Part D event | paid = covered plus non-covered plan paid |
| member_month | member x covered month | Part A/B buy-in or a Part D plan |
| member_coverage | member x unbroken plan period | SCD2 |

## Gold
| Table | Grain | Key columns |
|---|---|---|
| dim_member | member version | member_key, valid_from, valid_to, is_current; -1 is Unknown |
| dim_date | day | date |
| dim_diagnosis | code | diagnosis_code, in_icd10_2023 |
| dim_drug | 11-digit package code | drug_key; UNKNOWN for unmatched |
| dim_provider | provider number | provider_number |
| fct_claim | claim | paid, charged (header amounts), claim_status, version, days_late |
| fct_claim_line | claim line | line_charge only, so header paid cannot be summed here |
| fct_drug_event | drug event | paid, total_cost, patient_paid |
| fct_member_month | member x month | plan_id (NONE if no drug plan) |
| fct_claim_change | claim x version | paid_change as of the week it arrived (added for restatement) |

## Ops
| Table | Grain |
|---|---|
| file_audit | file delivery |
| reconciliation | delivery x check, plus gold checks |
| dq_results | source x rule |
| pipeline_runs | run |

`claim_type` / `source` is inpatient, outpatient or pde. A claim is identified by claim type and claim id.
