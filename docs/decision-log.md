# Decision log

| Decision | Why | Rejected |
|---|---|---|
| Bronze keeps raw text lines; parsing is in silver | CSV mode null-fills short rows and hides truncation | Auto Loader CSV mode |
| Current claim version by window, not AUTO CDC | A later file can prove a version conflicting; AUTO CDC cannot take back an applied change. It would also need a streaming source of accepted rows, which needs the whole history to decide | AUTO CDC, stateful streaming |
| A bad record holds its whole claim version | Header amounts sit on every line; loading half a claim would pay it on partial evidence | Line-level rejection |
| Drop files keep only the columns the model uses | Source has about 200 columns; smaller files, same problems | All columns |
| Added columns CLM_VERSION and CLM_STATUS | The source has no corrections or denials | Overloading source codes |
| Duplicate = a repeated line, or a claim version resent with identical content | Covers double delivery and repeated lines | File-level checksum only |
| Latest clean content of a claim version wins; older clean content is SUPERSEDED | A sender must be able to repair a rejected claim by sending it again | Calling any second copy conflicting, which would hold the claim for ever |
| Delivery checks look at the latest delivery of each file | A corrected resend must be able to reopen the gate | Checking every delivery ever received |
| Beneficiary files get row checks | They have no control totals | Trusting reference files |
| Gold rebuilt from silver each run | Small data; rerun safety by construction | Incremental MERGE (first thing to change at 100x) |
| Late file = arrival folder after process week | Matches how a sender works | Load timestamps |
| `fct_claim_change` added | Restatement needs what was known at each arrival | Delta time travel, which vacuum can remove |
| Gate copies tables one at a time | Simple; not atomic across tables | Schema swap, views over versions |
| Local Spark runs with ANSI mode on | Serverless does; catches cast errors early | Default off |
| Generator runs as a module with `claimslake.schema` shared | One file contract for sender and receiver | Duplicated column lists |
| `build` added as a tool | The bundle job ships a wheel | Notebook tasks |
| Mask member_id with a hash, not a constant | A constant collapsed every member into one for analysts | Blanking the ID |

Known limit: `analysis/q6_plan_changes.sql` joins silver to gold, so it returns no rows for a user who sees hashed IDs in gold. Analysts should not have silver access.
