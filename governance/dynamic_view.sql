-- Fallback that needs no account groups: a role table and a masked view.
-- Grant analysts SELECT on the view only. Replace ${schema}.
CREATE TABLE IF NOT EXISTS ${schema}.user_roles (user_name STRING, role STRING) USING delta;

CREATE OR REPLACE VIEW ${schema}.dim_member_secure AS
SELECT member_key, valid_from, valid_to, is_current, sex_code, race_code, state_code, county_code,
  CASE WHEN steward THEN member_id ELSE sha2(member_id, 256) END AS member_id,
  CASE WHEN steward THEN zip_code ELSE '*****' END AS zip_code,
  CASE WHEN steward THEN birth_date ELSE make_date(year(birth_date), 1, 1) END AS birth_date,
  CASE WHEN steward THEN death_date END AS death_date
FROM ${schema}.dim_member
CROSS JOIN (
  SELECT count(*) > 0 AS steward FROM ${schema}.user_roles
  WHERE user_name = current_user() AND role = 'steward'
);
