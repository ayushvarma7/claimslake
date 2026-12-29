-- Q4. Share of all paid that comes from the top 1%, 5% and 10% of members (synthetic).
WITH member_paid AS (
  SELECT member_id, sum(paid) AS paid FROM (
    SELECT member_id, paid FROM ${gold}.fct_claim
    UNION ALL SELECT member_id, paid FROM ${gold}.fct_drug_event)
  GROUP BY member_id
), ranked AS (
  SELECT paid,
         row_number() OVER (ORDER BY paid DESC, member_id) AS rnk,
         count(*) OVER () AS members,
         sum(paid) OVER () AS total
  FROM member_paid
)
SELECT top_percent, max(members) AS members_with_spend,
       count(*) AS members_in_group,
       round(sum(paid) / max(total), 4) AS share_of_paid
FROM ranked JOIN (SELECT explode(array(1, 5, 10, 20, 50)) AS top_percent)
  ON rnk <= ceil(members * top_percent / 100)
GROUP BY top_percent
ORDER BY top_percent;
