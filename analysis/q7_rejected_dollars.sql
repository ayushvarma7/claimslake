-- Q7. Which rules and files cause most rejected dollars? (Defects are injected.)
-- Paid is a header amount repeated on lines, so each rejected claim version counts once,
-- under the reason that caused the rejection rather than CLAIM_HELD.
WITH per_claim AS (
  SELECT source, delivery, claim_id, version, max(paid) AS paid,
         coalesce(min(CASE WHEN reason <> 'CLAIM_HELD' THEN reason END), 'CLAIM_HELD') AS reason
  FROM ${silver}.quarantine WHERE is_primary
  GROUP BY ALL
)
SELECT 'rule' AS dimension, reason AS value, count(*) AS claim_versions,
       coalesce(sum(greatest(paid, 0)), 0) AS rejected_paid
FROM per_claim GROUP BY reason
UNION ALL
(SELECT 'file', delivery, count(*), coalesce(sum(greatest(paid, 0)), 0)
 FROM per_claim GROUP BY delivery ORDER BY 4 DESC LIMIT 10)
ORDER BY dimension, rejected_paid DESC;
