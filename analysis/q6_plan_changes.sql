-- Q6. Members changing drug plan each year, and drug paid per member-month in the six months
-- before and after the change. Observational: no effect of the plan is implied.
WITH changes AS (
  SELECT member_id, valid_from AS changed_on,
         lag(plan_id) OVER (PARTITION BY member_id ORDER BY valid_from) AS old_plan, plan_id
  FROM ${silver}.member_coverage
), real_changes AS (
  SELECT member_id, changed_on FROM changes WHERE old_plan <> plan_id
), drug AS (
  SELECT member_id, trunc(service_date, 'MM') AS month, sum(paid) AS paid
  FROM ${gold}.fct_drug_event GROUP BY ALL
), windows AS (
  SELECT c.member_id, year(c.changed_on) AS year, c.changed_on,
         CASE WHEN mm.month < c.changed_on THEN 'before' ELSE 'after' END AS side,
         coalesce(d.paid, 0) AS paid
  FROM real_changes c
  JOIN ${gold}.fct_member_month mm ON mm.member_id = c.member_id
    AND mm.month >= add_months(c.changed_on, -6) AND mm.month < add_months(c.changed_on, 6)
    AND mm.plan_id <> 'NONE'  -- months without a drug plan cannot have drug spend
  LEFT JOIN drug d ON d.member_id = mm.member_id AND d.month = mm.month
  WHERE c.changed_on BETWEEN DATE'2015-07-01' AND DATE'2022-09-01'
)
SELECT year, count(DISTINCT member_id) AS members_changing,
       round(sum(CASE WHEN side = 'before' THEN paid END) / count_if(side = 'before'), 2)
         AS drug_pmpm_before,
       round(sum(CASE WHEN side = 'after' THEN paid END) / count_if(side = 'after'), 2)
         AS drug_pmpm_after
FROM windows GROUP BY year ORDER BY year;
