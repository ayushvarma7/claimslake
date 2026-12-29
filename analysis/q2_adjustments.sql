-- Q2. How much did replacements and voids (both injected) change paid, by week received?
-- Change = paid on the correction minus paid on the accepted original. Corrections whose
-- original was rejected are counted separately.
SELECT c.arrival_week,
  CASE WHEN c.frequency_code = '8' THEN 'void' ELSE 'replacement' END AS kind,
  count(*) AS corrections,
  count(o.claim_id) AS with_accepted_original,
  sum(c.paid - o.paid) AS paid_change
FROM ${silver}.claim_version c
LEFT JOIN ${silver}.claim_version o
  ON o.source = c.source AND o.claim_id = c.claim_id AND o.version = 1
WHERE c.version > 1
GROUP BY ALL
ORDER BY c.arrival_week, kind;
