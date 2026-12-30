-- Q9. Which drugs take the most plan paid amount? Unmatched codes stay as "Unknown drug".
WITH fills AS (
  SELECT coalesce(lower(d.generic_name), 'Unknown drug') AS generic_name,
         count(*) AS fills, sum(f.paid) AS paid, sum(f.patient_paid) AS patient_paid
  FROM ${gold}.fct_drug_event f
  LEFT JOIN ${gold}.dim_drug d ON d.drug_key = f.drug_key
  GROUP BY 1
)
SELECT generic_name, fills, paid, patient_paid,
       round(paid / sum(paid) OVER (), 4) AS share_of_paid
FROM fills
ORDER BY paid DESC, generic_name
LIMIT 15;
