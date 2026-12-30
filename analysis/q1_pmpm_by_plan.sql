-- Q1a. Paid per member per month, by service month and drug plan.
-- Voided claims carry paid 0. A member with no Part D plan that month is plan NONE.
-- The plan is the member's DRUG plan, used only to group members: paid also includes
-- institutional claims, which that plan does not cover.
WITH paid AS (
  SELECT member_id, trunc(service_date, 'MM') AS month, paid FROM ${gold}.fct_claim
  UNION ALL
  SELECT member_id, trunc(service_date, 'MM'), paid FROM ${gold}.fct_drug_event
), per_member AS (
  SELECT member_id, month, sum(paid) AS paid FROM paid GROUP BY ALL
)
SELECT mm.month, mm.plan_id, count(*) AS member_months,
       coalesce(sum(p.paid), 0) AS paid,
       round(coalesce(sum(p.paid), 0) / count(*), 2) AS paid_pmpm
FROM ${gold}.fct_member_month mm
LEFT JOIN per_member p ON p.member_id = mm.member_id AND p.month = mm.month
WHERE mm.month >= DATE'2022-01-01'
  AND mm.month <= (SELECT trunc(max(service_date), 'MM') FROM ${gold}.fct_claim)
GROUP BY mm.month, mm.plan_id
ORDER BY mm.month, mm.plan_id;
