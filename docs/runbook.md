# Runbook

## Publish gate failed
1. Query `ops.reconciliation WHERE NOT passed`. Published gold is still the previous good run.
2. `row_count`, `paid_sum` or `distinct_claims` at bronze: compare the file with its control file. Ask the sender to resend both. Do not edit totals to make it pass.
3. `every_record_accounted`: a pipeline bug. Stop and fix; add a test.
4. Gold checks: compare `candidate` with `silver`, fix, rerun the job.

## Missing file (freshness)
1. `check_landing` names the source and file, overdue by more than 3 weeks.
2. Get it from the sender and upload it with its control file into the folder for the week it arrives.
3. Rerun the job. Late records are placed by claim version, so totals match an on-time delivery (see `results/drills.md`).

## Corrupt or unannounced file
`check_landing` lists checksum mismatches and files without control files. Remove the bad copy and ask for a resend. If it was already ingested, full refresh the bronze table.

## Run killed or failed halfway
Rerun it. Streaming checkpoints skip files already in bronze; silver and gold are rebuilt.

## Redelivered file
Nothing to do: records are counted as duplicates.
