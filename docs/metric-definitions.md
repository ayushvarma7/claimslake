# Metric definitions

Implemented in `governance/claims_metrics_view.sql`.

| Metric | Definition |
|---|---|
| total_paid | institutional paid on current non-voided claims plus drug plan paid, by service month |
| claims | current non-voided institutional claims |
| denial_rate | denied claims / claims (denials are injected) |
| average_paid_per_claim | institutional paid / claims (denied claims count, with paid 0) |
| paid_pmpm | total_paid / covered member-months |
| readmission_rate_30d | stays followed by a new stay 1 to 30 days after discharge / index stays; same-day transfers and overlaps merged; last 30 days of data excluded |

Control total (per file): per claim version, the largest readable paid amount among records with the right field count. Truncated records contribute nothing.
