-- Metric definitions as a plain SQL view (fallback, and what local runs use).
-- One row per month. Replace ${schema}.
CREATE OR REPLACE VIEW ${schema}.claims_metrics AS
WITH claims AS (
  SELECT trunc(service_date, 'MM') AS month, sum(paid) AS institutional_paid, count(*) AS claims,
         count_if(claim_status = 'DENIED') AS denied_claims
  FROM ${schema}.fct_claim WHERE claim_status <> 'VOIDED' GROUP BY 1
), drugs AS (
  SELECT trunc(service_date, 'MM') AS month, sum(paid) AS drug_paid
  FROM ${schema}.fct_drug_event GROUP BY 1
), members AS (
  SELECT month, count(*) AS member_months FROM ${schema}.fct_member_month GROUP BY 1
), stays AS (
  SELECT member_id, service_date,
         coalesce(discharge_date, thru_date) AS end_date,
         admit_date
  FROM ${schema}.fct_claim
  WHERE claim_type = 'inpatient' AND claim_status <> 'VOIDED'
), marked AS (
  SELECT member_id, coalesce(admit_date, service_date) AS start_date, end_date,
    CASE WHEN coalesce(admit_date, service_date) <= max(end_date) OVER (
      PARTITION BY member_id ORDER BY coalesce(admit_date, service_date), end_date
      ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) THEN 0 ELSE 1 END AS new_stay
  FROM stays
), merged AS (
  SELECT member_id, stay_no, min(start_date) AS start_date, max(end_date) AS end_date
  FROM (SELECT *, sum(new_stay) OVER (PARTITION BY member_id ORDER BY start_date, end_date
          ROWS UNBOUNDED PRECEDING) AS stay_no FROM marked)
  GROUP BY member_id, stay_no
), readmit AS (
  SELECT trunc(end_date, 'MM') AS month, count(*) AS index_stays,
         count_if(datediff(next_start, end_date) <= 30) AS readmitted
  FROM (SELECT *, lead(start_date) OVER (PARTITION BY member_id ORDER BY start_date) AS next_start
        FROM merged)
  -- the last 30 days of data cannot show a readmission yet, so they are not index stays
  WHERE end_date <= (SELECT date_sub(max(end_date), 30) FROM merged)
  GROUP BY 1
)
SELECT month,
  coalesce(institutional_paid, 0) + coalesce(drug_paid, 0) AS total_paid,
  institutional_paid, drug_paid, claims, denied_claims,
  round(denied_claims / claims, 4) AS denial_rate,
  round(institutional_paid / claims, 2) AS average_paid_per_claim,
  member_months,
  round((coalesce(institutional_paid, 0) + coalesce(drug_paid, 0)) / member_months, 2) AS paid_pmpm,
  index_stays, readmitted, round(readmitted / index_stays, 4) AS readmission_rate_30d
FROM claims FULL JOIN drugs USING (month) LEFT JOIN members USING (month)
LEFT JOIN readmit USING (month)
WHERE month <= (SELECT trunc(max(service_date), 'MM') FROM ${schema}.fct_claim);
