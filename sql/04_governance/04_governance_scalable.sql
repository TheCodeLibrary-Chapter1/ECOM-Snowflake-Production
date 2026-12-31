-- ============================================================
-- 04_GOVERNANCE.SQL
-- ECOM governance: role scaffolding, PII masking, row access,
-- classification tags, data quality and recovery examples.
--
-- Prerequisites:
--   01_setup_ingest_scalable.sql completed
--   02_core_scd_scalable.sql completed
--   03_marts_dynamic_tables_scalable.sql completed
--
-- IMPORTANT:
--   * Some governance and data quality features require Enterprise
--     Edition or higher, depending on Snowflake feature entitlement.
--   * This script creates roles but does not grant them to users.
--   * Review the access model with your security administrator before
--     granting roles in a shared or production account.
-- ============================================================

USE DATABASE ECOM;

-- ------------------------------------------------------------
-- 1. GOVERNANCE ROLES
-- ------------------------------------------------------------

CREATE ROLE IF NOT EXISTS PII_ADMIN;
CREATE ROLE IF NOT EXISTS ANALYST_NORTH;
CREATE ROLE IF NOT EXISTS ECOM_ANALYST;

-- Do not grant these roles to users automatically.
-- An account/security administrator should grant only the required role:
-- GRANT ROLE PII_ADMIN TO USER <approved_user>;
-- GRANT ROLE ANALYST_NORTH TO USER <approved_user>;
-- GRANT ROLE ECOM_ANALYST TO USER <approved_user>;

-- ------------------------------------------------------------
-- 2. MASKING POLICIES
-- ------------------------------------------------------------

CREATE SCHEMA IF NOT EXISTS ECOM.GOV;

USE SCHEMA ECOM.GOV;

CREATE OR REPLACE MASKING POLICY ECOM.GOV.MASK_TEXT
    AS (V STRING)
    RETURNS STRING ->
    CASE
        WHEN IS_ROLE_IN_SESSION('PII_ADMIN') THEN V
        ELSE '***MASKED***'
    END;

CREATE OR REPLACE MASKING POLICY ECOM.GOV.MASK_DATE
    AS (V DATE)
    RETURNS DATE ->
    CASE
        WHEN IS_ROLE_IN_SESSION('PII_ADMIN') THEN V
        ELSE DATE_FROM_PARTS(YEAR(V), 1, 1)
    END;

-- Apply masking to customer PII columns.
-- Non-PII columns remain visible to authorized readers of DIM_CUSTOMER.

ALTER TABLE ECOM.CORE.DIM_CUSTOMER
    MODIFY COLUMN FIRST_NAME SET MASKING POLICY ECOM.GOV.MASK_TEXT,
    MODIFY COLUMN LAST_NAME SET MASKING POLICY ECOM.GOV.MASK_TEXT,
    MODIFY COLUMN EMAIL SET MASKING POLICY ECOM.GOV.MASK_TEXT,
    MODIFY COLUMN PHONE SET MASKING POLICY ECOM.GOV.MASK_TEXT,
    MODIFY COLUMN GOV_ID_FAKE SET MASKING POLICY ECOM.GOV.MASK_TEXT,
    MODIFY COLUMN ADDRESS SET MASKING POLICY ECOM.GOV.MASK_TEXT,
    MODIFY COLUMN DATE_OF_BIRTH SET MASKING POLICY ECOM.GOV.MASK_DATE;

-- RAW customer data and parsed email data also contain sensitive information.
-- Do not grant broad analyst access to ECOM.RAW or ECOM.CORE.EMAIL_PARSED.
-- Masking DIM_CUSTOMER does not automatically protect copies of PII elsewhere.

-- ------------------------------------------------------------
-- 3. ROW ACCESS POLICY
-- ------------------------------------------------------------
-- Example rule:
--   ANALYST_NORTH sees only region R1.
--   Other roles are not restricted by this policy.
--
-- Apply to the regional availability MART table.

CREATE OR REPLACE ROW ACCESS POLICY ECOM.GOV.REGION_RAP
    AS (RID STRING)
    RETURNS BOOLEAN ->
    CASE
        WHEN IS_ROLE_IN_SESSION('ANALYST_NORTH') THEN RID = 'R1'
        ELSE TRUE
    END;

ALTER DYNAMIC TABLE ECOM.MART.KPI_AVAILABILITY
    ADD ROW ACCESS POLICY ECOM.GOV.REGION_RAP ON (REGION_ID);

-- If the policy is already attached and needs changing, update the policy
-- definition rather than attempting to attach it a second time.

-- ------------------------------------------------------------
-- 4. CLASSIFICATION TAGS
-- ------------------------------------------------------------

CREATE TAG IF NOT EXISTS ECOM.GOV.PII_TYPE
    COMMENT = 'Identifies the category of personally identifiable information';

ALTER TABLE ECOM.CORE.DIM_CUSTOMER
    MODIFY COLUMN FIRST_NAME SET TAG ECOM.GOV.PII_TYPE = 'name',
    MODIFY COLUMN LAST_NAME SET TAG ECOM.GOV.PII_TYPE = 'name',
    MODIFY COLUMN EMAIL SET TAG ECOM.GOV.PII_TYPE = 'email',
    MODIFY COLUMN PHONE SET TAG ECOM.GOV.PII_TYPE = 'phone',
    MODIFY COLUMN DATE_OF_BIRTH SET TAG ECOM.GOV.PII_TYPE = 'date_of_birth',
    MODIFY COLUMN GOV_ID_FAKE SET TAG ECOM.GOV.PII_TYPE = 'government_identifier',
    MODIFY COLUMN ADDRESS SET TAG ECOM.GOV.PII_TYPE = 'address';

-- ------------------------------------------------------------
-- 5. DATA QUALITY METRIC
-- ------------------------------------------------------------
-- Example metric: count NULL customer IDs in RAW.ORDERS.
-- Data Metric Functions and trigger scheduling may require Enterprise
-- Edition or an enabled feature entitlement.

ALTER TABLE ECOM.RAW.ORDERS
    SET DATA_METRIC_SCHEDULE = 'TRIGGER_ON_CHANGES';

ALTER TABLE ECOM.RAW.ORDERS
    ADD DATA METRIC FUNCTION SNOWFLAKE.CORE.NULL_COUNT
    ON (CUSTOMER_ID);

-- Additional manual checks that can be run in any suitable edition:

-- Null customer IDs:
SELECT COUNT(*) AS NULL_CUSTOMER_ID_COUNT
FROM ECOM.RAW.ORDERS
WHERE CUSTOMER_ID IS NULL;

-- Invalid order timestamps:
SELECT COUNT(*) AS INVALID_ORDER_TIMESTAMP_COUNT
FROM ECOM.RAW.ORDERS
WHERE ORDER_TS IS NOT NULL
  AND TRY_TO_TIMESTAMP_NTZ(ORDER_TS) IS NULL;

-- Duplicate current customer versions:
SELECT CUSTOMER_ID, COUNT(*) AS CURRENT_VERSION_COUNT
FROM ECOM.CORE.DIM_CUSTOMER
WHERE IS_CURRENT = TRUE
GROUP BY CUSTOMER_ID
HAVING COUNT(*) > 1;

-- ------------------------------------------------------------
-- 6. ACCESS GRANTS
-- ------------------------------------------------------------
-- Minimal example grants. Review and adapt before production use.
-- Analysts get access to curated MART data, not RAW or parsed email data.
--
-- Note: policy evaluation does not replace object privileges.
-- A role needs USAGE on database/schema and SELECT on the target object.

GRANT USAGE ON DATABASE ECOM TO ROLE ECOM_ANALYST;
GRANT USAGE ON SCHEMA ECOM.MART TO ROLE ECOM_ANALYST;
GRANT SELECT ON ALL TABLES IN SCHEMA ECOM.MART TO ROLE ECOM_ANALYST;
GRANT SELECT ON ALL VIEWS IN SCHEMA ECOM.MART TO ROLE ECOM_ANALYST;

-- Dynamic Tables are table-like objects; the ALL TABLES grant covers
-- supported table objects in the schema. Verify effective privileges
-- using SHOW GRANTS TO ROLE ECOM_ANALYST.

-- Do not grant USAGE on ECOM.RAW or SELECT on ECOM.CORE.DIM_CUSTOMER
-- to ECOM_ANALYST in this example. Add narrowly scoped grants only if needed.

-- ------------------------------------------------------------
-- 7. TIME TRAVEL AND ZERO-COPY CLONE EXAMPLES
-- ------------------------------------------------------------
-- Time Travel retention depends on edition and object settings.
-- Replace the example timestamp/offset with a relevant recovery point.
--
-- Example query:
-- SELECT *
-- FROM ECOM.CORE.DIM_PRODUCT
-- AT (OFFSET => -3600);
--
-- Example clone for development/testing:
-- CREATE DATABASE ECOM_DEV CLONE ECOM;
--
-- Run cloning only when appropriate for your account, data sensitivity,
-- retention requirements and storage/cost policies.

-- ------------------------------------------------------------
-- 8. GOVERNANCE VALIDATION
-- ------------------------------------------------------------

SHOW MASKING POLICIES IN SCHEMA ECOM.GOV;
SHOW ROW ACCESS POLICIES IN SCHEMA ECOM.GOV;
SHOW TAGS IN SCHEMA ECOM.GOV;

-- Inspect policy attachments on customer columns:
SELECT
    POLICY_NAME,
    REF_COLUMN_NAME,
    POLICY_KIND,
    POLICY_STATUS
FROM TABLE(
    ECOM.INFORMATION_SCHEMA.POLICY_REFERENCES(
        REF_ENTITY_NAME => 'ECOM.CORE.DIM_CUSTOMER',
        REF_ENTITY_DOMAIN => 'TABLE'
    )
);

-- Inspect grants:
SHOW GRANTS TO ROLE ECOM_ANALYST;
SHOW GRANTS TO ROLE PII_ADMIN;
SHOW GRANTS TO ROLE ANALYST_NORTH;

-- Test masking by switching to an authorized role in a separate worksheet:
-- USE ROLE ECOM_ANALYST;
-- SELECT CUSTOMER_ID, FIRST_NAME, EMAIL, DATE_OF_BIRTH
-- FROM ECOM.CORE.DIM_CUSTOMER
-- LIMIT 10;
--
-- Then test with PII_ADMIN after an administrator grants that role:
-- USE ROLE PII_ADMIN;
-- SELECT CUSTOMER_ID, FIRST_NAME, EMAIL, DATE_OF_BIRTH
-- FROM ECOM.CORE.DIM_CUSTOMER
-- LIMIT 10;

-- IMPORTANT:
-- 1. Role creation does not assign roles to users.
-- 2. PII_ADMIN must be granted only to approved users.
-- 3. The example row policy restricts ANALYST_NORTH to region R1.
-- 4. Raw and email data require their own access controls.
-- 5. Validate feature availability in your Snowflake edition before
--    running the data metric section.
