-- Q8. Which diagnosis groups take the most institutional paid amount?
-- Three character ICD-10 group of the principal diagnosis. Voided claims excluded.
WITH spend AS (
  SELECT coalesce(d.diagnosis_group, 'Unknown') AS diagnosis_group,
         min(d.description) AS example_description,
         count(*) AS claims, sum(c.paid) AS paid
  FROM ${gold}.fct_claim c
  LEFT JOIN ${gold}.dim_diagnosis d ON d.diagnosis_code = c.diagnosis_code
  WHERE c.claim_status <> 'VOIDED'
  GROUP BY 1
)
SELECT diagnosis_group, example_description, claims, paid,
       round(paid / sum(paid) OVER (), 4) AS share_of_paid,
       round(sum(paid) OVER (ORDER BY paid DESC, diagnosis_group) / sum(paid) OVER (), 4)
         AS cumulative_share
FROM spend
ORDER BY paid DESC, diagnosis_group
LIMIT 15;
