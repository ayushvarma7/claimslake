-- Q10. Inpatient length of stay and paid per day, by diagnosis group (20 stays or more).
-- A same day stay counts as one day.
WITH stays AS (
  SELECT coalesce(d.diagnosis_group, 'Unknown') AS diagnosis_group, c.paid,
         greatest(datediff(c.discharge_date, c.admit_date), 1) AS days
  FROM ${gold}.fct_claim c
  LEFT JOIN ${gold}.dim_diagnosis d ON d.diagnosis_code = c.diagnosis_code
  WHERE c.claim_type = 'inpatient' AND c.claim_status = 'PAID'
    AND c.admit_date IS NOT NULL AND c.discharge_date IS NOT NULL
)
SELECT diagnosis_group, count(*) AS stays, round(avg(days), 2) AS average_days,
       round(sum(paid) / sum(days), 2) AS paid_per_day, sum(paid) AS paid
FROM stays
GROUP BY diagnosis_group
HAVING count(*) >= 20
ORDER BY paid DESC, diagnosis_group
LIMIT 15;
