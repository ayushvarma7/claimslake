-- Q11. Paid per member per month by age band and sex code, age taken on the service date.
-- Member months and claims both use the member version valid at that time (member_key).
WITH months AS (
  SELECT m.sex_code, floor(months_between(mm.month, m.birth_date) / 12) AS age,
         1 AS member_months, CAST(0 AS DECIMAL(12,2)) AS paid
  FROM ${gold}.fct_member_month mm
  JOIN ${gold}.dim_member m ON m.member_key = mm.member_key
), spend AS (
  SELECT m.sex_code, floor(months_between(f.service_date, m.birth_date) / 12) AS age,
         0 AS member_months, f.paid
  FROM (
    SELECT member_key, service_date, paid FROM ${gold}.fct_claim WHERE claim_status <> 'VOIDED'
    UNION ALL
    SELECT member_key, service_date, paid FROM ${gold}.fct_drug_event
  ) f
  JOIN ${gold}.dim_member m ON m.member_key = f.member_key
)
SELECT CASE WHEN age < 65 THEN '1 under 65' WHEN age < 75 THEN '2 65 to 74'
            WHEN age < 85 THEN '3 75 to 84' ELSE '4 85 and over' END AS age_band,
       CASE sex_code WHEN '1' THEN 'male' WHEN '2' THEN 'female' ELSE 'unknown' END AS sex,
       sum(member_months) AS member_months, sum(paid) AS paid,
       round(sum(paid) / nullif(sum(member_months), 0), 2) AS paid_pmpm
FROM (SELECT * FROM months UNION ALL SELECT * FROM spend)
GROUP BY 1, 2
ORDER BY 1, 2;
