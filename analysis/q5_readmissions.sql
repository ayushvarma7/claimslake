-- Q5. 30-day inpatient readmission rate. Rule: voided claims are excluded. A claim that
-- starts on or before the previous discharge (same-day transfer or overlap) is merged into
-- that stay. A readmission is a new stay starting 1 to 30 days after discharge. Stays ending
-- in the last 30 days of data are not index stays. Deaths are not excluded.
-- The source data generator does not model care pathways: this is not a clinical finding.
SELECT sum(index_stays) AS index_stays, sum(readmitted) AS readmitted,
       round(sum(readmitted) / sum(index_stays), 4) AS readmission_rate_30d
FROM ${gold}.claims_metrics;
