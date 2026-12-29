-- Q3. Denial rate by provider and by diagnosis group. DENIALS ARE INJECTED at random, so
-- differences between providers are noise and say nothing about any real provider.
-- Groups with fewer than 200 claims are not shown.
SELECT 'provider' AS dimension, provider_number AS value, count(*) AS claims,
       count_if(claim_status = 'DENIED') AS denied,
       round(count_if(claim_status = 'DENIED') / count(*), 4) AS denial_rate
FROM ${gold}.fct_claim WHERE claim_status <> 'VOIDED'
GROUP BY provider_number HAVING count(*) >= 200
UNION ALL
SELECT 'diagnosis_group', d.diagnosis_group, count(*),
       count_if(f.claim_status = 'DENIED'),
       round(count_if(f.claim_status = 'DENIED') / count(*), 4)
FROM ${gold}.fct_claim f JOIN ${gold}.dim_diagnosis d USING (diagnosis_code)
WHERE f.claim_status <> 'VOIDED'
GROUP BY d.diagnosis_group HAVING count(*) >= 200
ORDER BY dimension, denial_rate DESC, value;
