-- Unity Catalog column masks. Run once per target after the first publish.
-- Replace ${schema} with the gold schema. Needs groups claims_steward and claims_analyst.
-- publish_gate uses CREATE OR REPLACE TABLE, which drops masks: rerun this after publishing,
-- or grant analysts only the masked view in dynamic_view.sql (preferred).
CREATE OR REPLACE FUNCTION ${schema}.mask_text(v STRING)
  RETURN CASE WHEN is_account_group_member('claims_steward') THEN v ELSE '*****' END;
CREATE OR REPLACE FUNCTION ${schema}.mask_date(v DATE)
  RETURN CASE WHEN is_account_group_member('claims_steward') THEN v ELSE make_date(year(v), 1, 1) END;

ALTER TABLE ${schema}.dim_member ALTER COLUMN member_id SET MASK ${schema}.mask_text;
ALTER TABLE ${schema}.dim_member ALTER COLUMN zip_code SET MASK ${schema}.mask_text;
ALTER TABLE ${schema}.dim_member ALTER COLUMN birth_date SET MASK ${schema}.mask_date;
ALTER TABLE ${schema}.fct_claim ALTER COLUMN member_id SET MASK ${schema}.mask_text;
ALTER TABLE ${schema}.fct_drug_event ALTER COLUMN member_id SET MASK ${schema}.mask_text;
ALTER TABLE ${schema}.fct_member_month ALTER COLUMN member_id SET MASK ${schema}.mask_text;
