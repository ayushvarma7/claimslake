-- Unity Catalog metric view over institutional claims only (drug events are a separate fact).
-- Paid per member per month and readmission need a second grain; they stay in the SQL view.
CREATE OR REPLACE VIEW ${schema}.claims_metric_view WITH METRICS LANGUAGE YAML AS $$
version: 0.1
source: ${schema}.fct_claim
filter: claim_status <> 'VOIDED'
dimensions:
  - name: service_month
    expr: date_trunc('MONTH', service_date)
  - name: claim_type
    expr: claim_type
  - name: provider_number
    expr: provider_number
measures:
  - name: institutional_paid
    expr: sum(paid)
  - name: claims
    expr: count(1)
  - name: denial_rate
    expr: count_if(claim_status = 'DENIED') / count(1)
  - name: average_paid_per_claim
    expr: sum(paid) / count(1)
$$;
