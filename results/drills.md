# Failure drills (local Spark, not Databricks)

Run 2026-12-29.

| Drill | Result | Detail |
|---|---|---|
| killed during ingest, then during silver, then retried | pass | `{"exit_codes": [-9, -9], "published_after_first_kill": false, "gold_hash_equals_uninterrupted_run": true}` |
| full refresh into a scratch folder gives identical gold | pass | `{"hash": "79ac86b673646286"}` |
| every delivery accounted for | pass | `{"deliveries": 265, "control_rows": 1191925, "bronze_data_rows": 1191925, "unaccounted_deliveries": 0, "rescued_rows": 199}` |
| rerun with no new files adds no rows | pass | `{"bronze_rows_added": 0}` |
| coverage periods never overlap | pass | `{"periods": 23178, "overlaps": 0}` |
| redelivered file changes nothing in gold | pass | `{"file": "outpatient_2022-01-03.txt", "rows_redelivered": 1734}` |
| corrupted control total fails the gate and leaves published gold unchanged | pass | `{"failed_checks": [{"delivery": "inpatient/2022-01-03/inpatient_2022-01-03.txt", "check_name": "paid_sum", "expected": "371952.19", "actual": "371852.19"}]}` |
| withheld file raises a freshness alert | pass | `{"missing": ["pde/pde_2023-01-02.txt"]}` |
| late file is correct after catch-up | pass | `{"recovery_seconds": 77.8, "compared_without": ["arrival_week", "days_late", "effective_paid", "paid_change", "is_first_arrival"]}` |
