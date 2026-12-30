# Runbook

## Publish gate failed
1. Query `ops.reconciliation WHERE NOT passed`. Published gold is still the previous good run.
2. `row_count`, `paid_sum` or `distinct_claims` at bronze: compare the file with its control file. Ask the sender to resend both under the same file name in a later arrival week; only the latest delivery of a file is checked. Do not edit totals to make it pass.
3. `paid_total`, `row_count`, `no_claim_lost` or `unique_key` at gold: a pipeline bug. Fix it, add a test, rerun.
4. `member_version_found`: a claim has a service date outside every enrolment year of its member. Check the beneficiary files.

## Missing file (freshness)
1. `check_landing` names the source and file, overdue by more than 3 weeks as of today. To replay an earlier day, pass `--as-of YYYY-MM-DD`.
2. Get it from the sender and upload it with its control file into the folder for the week it arrives.
3. Rerun the job. Late records are placed by claim version, so totals match an on-time delivery (see `results/drills.md`).

## Corrupt or unannounced file
`check_landing` lists checksum mismatches and files without control files. Remove the bad copy and ask for a resend. If it was already ingested, full refresh the bronze table.

## Run killed or failed halfway
Rerun it. Streaming checkpoints skip files already in bronze; silver and gold are rebuilt.

## Redelivered file
Identical content: nothing to do, records are counted as duplicates.

## Rejected claims
Ask the sender to send the corrected claim with the same version in a later file. The clean copy is accepted and gold picks it up on the next run.
