-- Unity Catalog column masks. Run once per target after the first publish.
-- Replace ${schema} with the gold schema. Needs groups claims_steward and claims_analyst.
-- Masks stayed in place after publish_gate replaced the tables (checked on Databricks).
-- member_id is hashed, not blanked, so per-member counts and joins stay correct for analysts.
-- The hash is unsalted: it is pseudonymous, not anonymous.
CREATE OR REPLACE FUNCTION ${schema}.mask_text(v STRING)
  RETURN CASE WHEN is_account_group_member('claims_steward') THEN v ELSE '*****' END;
CREATE OR REPLACE FUNCTION ${schema}.mask_id(v STRING)
  RETURN CASE WHEN is_account_group_member('claims_steward') THEN v ELSE sha2(v, 256) END;
CREATE OR REPLACE FUNCTION ${schema}.mask_date(v DATE)
  RETURN CASE WHEN is_account_group_member('claims_steward') THEN v ELSE make_date(year(v), 1, 1) END;

ALTER TABLE ${schema}.dim_member ALTER COLUMN member_id SET MASK ${schema}.mask_id;
ALTER TABLE ${schema}.dim_member ALTER COLUMN zip_code SET MASK ${schema}.mask_text;
ALTER TABLE ${schema}.dim_member ALTER COLUMN birth_date SET MASK ${schema}.mask_date;
ALTER TABLE ${schema}.fct_claim ALTER COLUMN member_id SET MASK ${schema}.mask_id;
ALTER TABLE ${schema}.fct_drug_event ALTER COLUMN member_id SET MASK ${schema}.mask_id;
ALTER TABLE ${schema}.fct_member_month ALTER COLUMN member_id SET MASK ${schema}.mask_id;
