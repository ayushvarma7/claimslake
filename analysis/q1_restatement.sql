-- Q1b. Restatement triangle: paid for a service month as known N weeks after the month closed.
-- Institutional claims count their change on arrival; drug events count when they arrive.
-- A cell is blank when the data does not yet reach that far.
WITH moves AS (
  SELECT trunc(service_date, 'MM') AS month, arrival_week, paid_change AS amount
  FROM ${gold}.fct_claim_change
  UNION ALL
  SELECT trunc(service_date, 'MM'), arrival_week, paid FROM ${gold}.fct_drug_event
), horizon AS (
  SELECT max(arrival_week) AS last_week FROM moves
), months AS (
  SELECT DISTINCT month FROM moves
  WHERE month BETWEEN DATE'2022-01-01' AND DATE'2022-12-01'
)
SELECT m.month,
  CASE WHEN date_add(last_day(m.month), 14) <= h.last_week THEN
    sum(CASE WHEN v.arrival_week <= date_add(last_day(m.month), 14) THEN v.amount END) END
    AS after_2_weeks,
  CASE WHEN date_add(last_day(m.month), 28) <= h.last_week THEN
    sum(CASE WHEN v.arrival_week <= date_add(last_day(m.month), 28) THEN v.amount END) END
    AS after_4_weeks,
  CASE WHEN date_add(last_day(m.month), 56) <= h.last_week THEN
    sum(CASE WHEN v.arrival_week <= date_add(last_day(m.month), 56) THEN v.amount END) END
    AS after_8_weeks,
  sum(v.amount) AS latest
FROM months m JOIN moves v ON v.month = m.month CROSS JOIN horizon h
GROUP BY m.month, h.last_week
ORDER BY m.month;
