-- ============================================================
-- 02_CORE_SCD.SQL
-- Scalable CORE processing: typed dimensions, SCD1/SCD2,
-- stream consumers, and stage-file extraction.
--
-- Prerequisite:
--   01_setup_ingest_scalable.sql has completed successfully.
--
-- This script creates tasks but does not resume them.
-- Resume tasks in the final start/test script after validation.
-- ============================================================

USE DATABASE ECOM;
USE SCHEMA ECOM.CORE;

-- ------------------------------------------------------------
-- 1. CORE TABLES
-- ------------------------------------------------------------

CREATE TABLE IF NOT EXISTS ECOM.CORE.DIM_REGION (
    REGION_ID STRING,
    REGION_NAME STRING,
    SOURCE_UPDATED_AT TIMESTAMP_NTZ,
    _PROCESSED_AT TIMESTAMP_NTZ
);

-- SCD Type 1: latest valid product attributes overwrite prior values.
CREATE TABLE IF NOT EXISTS ECOM.CORE.DIM_PRODUCT (
    PRODUCT_ID STRING,
    PRODUCT_NAME STRING,
    CATEGORY STRING,
    BRAND STRING,
    UNIT_PRICE NUMBER(12,2),
    UNIT_COST NUMBER(12,2),
    IS_ACTIVE STRING,
    UPDATED_AT TIMESTAMP_NTZ,
    _PROCESSED_AT TIMESTAMP_NTZ
);

-- SCD Type 2: retain historical customer versions.
CREATE TABLE IF NOT EXISTS ECOM.CORE.DIM_CUSTOMER (
    CUSTOMER_SK NUMBER AUTOINCREMENT,
    CUSTOMER_ID STRING,
    FIRST_NAME STRING,
    LAST_NAME STRING,
    EMAIL STRING,
    PHONE STRING,
    DATE_OF_BIRTH DATE,
    GOV_ID_FAKE STRING,
    ADDRESS STRING,
    CITY STRING,
    STATE STRING,
    REGION_ID STRING,
    LOYALTY_TIER STRING,
    VALID_FROM TIMESTAMP_NTZ,
    VALID_TO TIMESTAMP_NTZ,
    IS_CURRENT BOOLEAN,
    ROW_HASH NUMBER(19,0),
    _PROCESSED_AT TIMESTAMP_NTZ
);

-- Captures append-only order stream events so ORDERS_S is consumed.
-- FACT_SALES can continue to read the RAW order table in File 03.
CREATE TABLE IF NOT EXISTS ECOM.CORE.ORDER_CHANGE_LOG (
    ORDER_ID STRING,
    SESSION_ID STRING,
    CUSTOMER_ID STRING,
    ORDER_TS STRING,
    ORDER_STATUS STRING,
    PAYMENT_METHOD STRING,
    SOURCE_UPDATED_AT STRING,
    SOURCE_FILE STRING,
    SOURCE_LOADED_AT TIMESTAMP_NTZ,
    STREAM_ACTION STRING,
    STREAM_IS_UPDATE BOOLEAN,
    STREAM_ROW_ID STRING,
    CAPTURED_AT TIMESTAMP_NTZ
);

-- Parsed email content. AI_EXTRACT usage may incur Cortex AI credits.
CREATE TABLE IF NOT EXISTS ECOM.CORE.EMAIL_PARSED (
    FILE_PATH STRING,
    EXTRACTED VARIANT,
    PARSED_AT TIMESTAMP_NTZ,
    FILE_MD5 STRING,
    FILE_SIZE NUMBER
);

-- Bring tables created by the original File 02 up to the revised schema.
ALTER TABLE ECOM.CORE.DIM_REGION
    ADD COLUMN IF NOT EXISTS SOURCE_UPDATED_AT TIMESTAMP_NTZ,
    ADD COLUMN IF NOT EXISTS _PROCESSED_AT TIMESTAMP_NTZ;

ALTER TABLE ECOM.CORE.DIM_PRODUCT
    ADD COLUMN IF NOT EXISTS _PROCESSED_AT TIMESTAMP_NTZ;

ALTER TABLE ECOM.CORE.DIM_CUSTOMER
    ADD COLUMN IF NOT EXISTS _PROCESSED_AT TIMESTAMP_NTZ;

ALTER TABLE ECOM.CORE.EMAIL_PARSED
    ADD COLUMN IF NOT EXISTS FILE_MD5 STRING,
    ADD COLUMN IF NOT EXISTS FILE_SIZE NUMBER;

-- ------------------------------------------------------------
-- 2. SCD TYPE 1: PRODUCT TASK
-- ------------------------------------------------------------
-- Deduplicate each stream batch to one latest valid record per product.
-- TRY_TO_* conversions prevent malformed values from failing the task.
-- Invalid timestamps are excluded here and should be captured by a
-- separate data-quality/reject process in a later enhancement.

CREATE OR REPLACE TASK ECOM.RAW.T_PRODUCT
    WAREHOUSE = ECOM_TRANSFORM_WH
    WHEN SYSTEM$STREAM_HAS_DATA('ECOM.RAW.PRODUCTS_S')
AS
MERGE INTO ECOM.CORE.DIM_PRODUCT AS D
USING (
    SELECT
        PRODUCT_ID,
        PRODUCT_NAME,
        CATEGORY,
        BRAND,
        TRY_TO_NUMBER(UNIT_PRICE, 12, 2) AS UNIT_PRICE,
        TRY_TO_NUMBER(UNIT_COST, 12, 2) AS UNIT_COST,
        IS_ACTIVE,
        TRY_TO_TIMESTAMP_NTZ(UPDATED_AT) AS UPDATED_AT
    FROM ECOM.RAW.PRODUCTS_S
    WHERE METADATA$ACTION = 'INSERT'
      AND PRODUCT_ID IS NOT NULL
      AND TRY_TO_TIMESTAMP_NTZ(UPDATED_AT) IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY PRODUCT_ID
        ORDER BY
            TRY_TO_TIMESTAMP_NTZ(UPDATED_AT) DESC,
            _LOADED_AT DESC,
            _FILE DESC,
            _FILE_ROW_NUMBER DESC
    ) = 1
) AS S
ON D.PRODUCT_ID = S.PRODUCT_ID
WHEN MATCHED AND (
       D.UPDATED_AT IS NULL
       OR S.UPDATED_AT > D.UPDATED_AT
) THEN UPDATE SET
    D.PRODUCT_NAME = S.PRODUCT_NAME,
    D.CATEGORY = S.CATEGORY,
    D.BRAND = S.BRAND,
    D.UNIT_PRICE = S.UNIT_PRICE,
    D.UNIT_COST = S.UNIT_COST,
    D.IS_ACTIVE = S.IS_ACTIVE,
    D.UPDATED_AT = S.UPDATED_AT,
    D._PROCESSED_AT = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT (
    PRODUCT_ID, PRODUCT_NAME, CATEGORY, BRAND,
    UNIT_PRICE, UNIT_COST, IS_ACTIVE, UPDATED_AT, _PROCESSED_AT
) VALUES (
    S.PRODUCT_ID, S.PRODUCT_NAME, S.CATEGORY, S.BRAND,
    S.UNIT_PRICE, S.UNIT_COST, S.IS_ACTIVE, S.UPDATED_AT, CURRENT_TIMESTAMP()
);

-- ------------------------------------------------------------
-- 3. SCD TYPE 2: CUSTOMER TASK
-- ------------------------------------------------------------
-- One latest source image per customer is applied per stream batch.
-- Changed current rows are closed, then the new current version is inserted.
-- New customers use their source UPDATED_AT as VALID_FROM.
--
-- Note: if every intermediate change in a batch must be historized (rather
-- than only the latest image per customer), use an event-by-event processing
-- design with a stable source sequence/change timestamp.

CREATE OR REPLACE TASK ECOM.RAW.T_CUSTOMER
    WAREHOUSE = ECOM_TRANSFORM_WH
    WHEN SYSTEM$STREAM_HAS_DATA('ECOM.RAW.CUSTOMERS_S')
AS
BEGIN
    BEGIN TRANSACTION;

    -- Close the current version only when tracked attributes changed
    -- and the incoming source timestamp is newer.
    UPDATE ECOM.CORE.DIM_CUSTOMER AS D
       SET VALID_TO = S.UPDATED_AT,
           IS_CURRENT = FALSE,
           _PROCESSED_AT = CURRENT_TIMESTAMP()
      FROM (
          SELECT
              CUSTOMER_ID,
              TRY_TO_TIMESTAMP_NTZ(UPDATED_AT) AS UPDATED_AT,
              HASH(
                  FIRST_NAME, LAST_NAME, EMAIL, PHONE,
                  TRY_TO_DATE(DATE_OF_BIRTH), GOV_ID_FAKE, ADDRESS,
                  CITY, STATE, REGION_ID, LOYALTY_TIER
              ) AS ROW_HASH
          FROM ECOM.RAW.CUSTOMERS_S
          WHERE METADATA$ACTION = 'INSERT'
            AND CUSTOMER_ID IS NOT NULL
            AND TRY_TO_TIMESTAMP_NTZ(UPDATED_AT) IS NOT NULL
          QUALIFY ROW_NUMBER() OVER (
              PARTITION BY CUSTOMER_ID
              ORDER BY
                  TRY_TO_TIMESTAMP_NTZ(UPDATED_AT) DESC,
                  _LOADED_AT DESC,
                  _FILE DESC,
                  _FILE_ROW_NUMBER DESC
          ) = 1
      ) AS S
     WHERE D.CUSTOMER_ID = S.CUSTOMER_ID
       AND D.IS_CURRENT = TRUE
       AND D.ROW_HASH <> S.ROW_HASH
       AND S.UPDATED_AT > D.VALID_FROM;

    -- Insert a new customer or the new version of a changed customer.
    -- Unchanged customers are excluded by comparing the latest historical
    -- version hash and the source timestamp.
    INSERT INTO ECOM.CORE.DIM_CUSTOMER (
        CUSTOMER_ID, FIRST_NAME, LAST_NAME, EMAIL, PHONE,
        DATE_OF_BIRTH, GOV_ID_FAKE, ADDRESS, CITY, STATE,
        REGION_ID, LOYALTY_TIER, VALID_FROM, VALID_TO,
        IS_CURRENT, ROW_HASH, _PROCESSED_AT
    )
    SELECT
        S.CUSTOMER_ID,
        S.FIRST_NAME,
        S.LAST_NAME,
        S.EMAIL,
        S.PHONE,
        TRY_TO_DATE(S.DATE_OF_BIRTH),
        S.GOV_ID_FAKE,
        S.ADDRESS,
        S.CITY,
        S.STATE,
        S.REGION_ID,
        S.LOYALTY_TIER,
        S.UPDATED_AT,
        '9999-12-31'::TIMESTAMP_NTZ,
        TRUE,
        S.ROW_HASH,
        CURRENT_TIMESTAMP()
    FROM (
        SELECT
            CUSTOMER_ID,
            FIRST_NAME,
            LAST_NAME,
            EMAIL,
            PHONE,
            DATE_OF_BIRTH,
            GOV_ID_FAKE,
            ADDRESS,
            CITY,
            STATE,
            REGION_ID,
            LOYALTY_TIER,
            TRY_TO_TIMESTAMP_NTZ(UPDATED_AT) AS UPDATED_AT,
            HASH(
                FIRST_NAME, LAST_NAME, EMAIL, PHONE,
                TRY_TO_DATE(DATE_OF_BIRTH), GOV_ID_FAKE, ADDRESS,
                CITY, STATE, REGION_ID, LOYALTY_TIER
            ) AS ROW_HASH
        FROM ECOM.RAW.CUSTOMERS_S
        WHERE METADATA$ACTION = 'INSERT'
          AND CUSTOMER_ID IS NOT NULL
          AND TRY_TO_TIMESTAMP_NTZ(UPDATED_AT) IS NOT NULL
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY CUSTOMER_ID
            ORDER BY
                TRY_TO_TIMESTAMP_NTZ(UPDATED_AT) DESC,
                _LOADED_AT DESC,
                _FILE DESC,
                _FILE_ROW_NUMBER DESC
        ) = 1
    ) AS S
    LEFT JOIN (
        SELECT
            CUSTOMER_ID,
            MAX(VALID_FROM) AS MAX_VALID_FROM,
            MAX(IFF(IS_CURRENT, ROW_HASH, NULL)) AS CURRENT_ROW_HASH
        FROM ECOM.CORE.DIM_CUSTOMER
        GROUP BY CUSTOMER_ID
    ) AS H
      ON H.CUSTOMER_ID = S.CUSTOMER_ID
    WHERE
        -- First-ever version, or a genuinely newer changed version.
        H.CUSTOMER_ID IS NULL
        OR (
            S.UPDATED_AT > H.MAX_VALID_FROM
            AND S.ROW_HASH <> COALESCE(H.CURRENT_ROW_HASH, -1)
        );

    COMMIT;

EXCEPTION
    WHEN OTHER THEN
        ROLLBACK;
        RAISE;
END;

-- ------------------------------------------------------------
-- 4. ORDER STREAM CONSUMER
-- ------------------------------------------------------------
-- ORDERS_S was created in File 01. Consume it explicitly to prevent
-- an unused stream from becoming stale. This is an append-only capture
-- log; the MART fact table continues to use RAW.ORDERS in File 03.

CREATE OR REPLACE TASK ECOM.RAW.T_ORDER_CAPTURE
    WAREHOUSE = ECOM_TRANSFORM_WH
    WHEN SYSTEM$STREAM_HAS_DATA('ECOM.RAW.ORDERS_S')
AS
INSERT INTO ECOM.CORE.ORDER_CHANGE_LOG (
    ORDER_ID, SESSION_ID, CUSTOMER_ID, ORDER_TS,
    ORDER_STATUS, PAYMENT_METHOD, SOURCE_UPDATED_AT,
    SOURCE_FILE, SOURCE_LOADED_AT,
    STREAM_ACTION, STREAM_IS_UPDATE, STREAM_ROW_ID, CAPTURED_AT
)
SELECT
    ORDER_ID,
    SESSION_ID,
    CUSTOMER_ID,
    ORDER_TS,
    ORDER_STATUS,
    PAYMENT_METHOD,
    UPDATED_AT,
    _FILE,
    _LOADED_AT,
    METADATA$ACTION,
    METADATA$ISUPDATE,
    METADATA$ROW_ID,
    CURRENT_TIMESTAMP()
FROM ECOM.RAW.ORDERS_S
WHERE METADATA$ACTION = 'INSERT';

-- ------------------------------------------------------------
-- 5. EMAIL FILE EXTRACTION TASK
-- ------------------------------------------------------------
-- Uses the stage stream created in File 01.
-- AI_EXTRACT may require an eligible Snowflake account/region and
-- consumes Cortex AI credits. Keep this task suspended until tested.

CREATE OR REPLACE TASK ECOM.RAW.T_EMAIL
    WAREHOUSE = ECOM_TRANSFORM_WH
    WHEN SYSTEM$STREAM_HAS_DATA('ECOM.RAW.EMAILS_S')
AS
INSERT INTO ECOM.CORE.EMAIL_PARSED (
    FILE_PATH, EXTRACTED, PARSED_AT, FILE_MD5, FILE_SIZE
)
SELECT
    RELATIVE_PATH,
    AI_EXTRACT(
        FILE => TO_FILE('@ECOM.RAW.LANDING', RELATIVE_PATH),
        RESPONSEFORMAT => {
            'order_id': 'What is the order ID?',
            'issue': 'What is the problem?',
            'deadline': 'By when is help needed?'
        }
    ),
    CURRENT_TIMESTAMP(),
    MD5,
    SIZE
FROM ECOM.RAW.EMAILS_S
WHERE METADATA$ACTION = 'INSERT'
  AND LOWER(RELATIVE_PATH) LIKE '%.txt';

-- ------------------------------------------------------------
-- 6. REGION DIMENSION REFRESH
-- ------------------------------------------------------------
-- Region is a small reference dimension; a periodic MERGE is sufficient.
-- Uses TRY_TO_* only where applicable; region identifiers remain strings.

CREATE OR REPLACE TASK ECOM.RAW.T_REGION
    WAREHOUSE = ECOM_TRANSFORM_WH
    SCHEDULE = '60 MINUTE'
AS
MERGE INTO ECOM.CORE.DIM_REGION AS D
USING (
    SELECT
        REGION_ID,
        REGION_NAME,
        _LOADED_AT AS SOURCE_UPDATED_AT
    FROM ECOM.RAW.REGIONS
    WHERE REGION_ID IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY REGION_ID
        ORDER BY _LOADED_AT DESC, _FILE DESC, _FILE_ROW_NUMBER DESC
    ) = 1
) AS S
ON D.REGION_ID = S.REGION_ID
WHEN MATCHED AND (
    D.REGION_NAME IS DISTINCT FROM S.REGION_NAME
) THEN UPDATE SET
    D.REGION_NAME = S.REGION_NAME,
    D.SOURCE_UPDATED_AT = S.SOURCE_UPDATED_AT,
    D._PROCESSED_AT = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT (
    REGION_ID, REGION_NAME, SOURCE_UPDATED_AT, _PROCESSED_AT
) VALUES (
    S.REGION_ID, S.REGION_NAME, S.SOURCE_UPDATED_AT, CURRENT_TIMESTAMP()
);

-- ------------------------------------------------------------
-- 7. VALIDATION QUERIES
-- ------------------------------------------------------------

SHOW TASKS IN SCHEMA ECOM.RAW;

SELECT
    TABLE_SCHEMA,
    TABLE_NAME
FROM ECOM.INFORMATION_SCHEMA.TABLES
WHERE TABLE_SCHEMA = 'CORE'
  AND TABLE_NAME IN (
      'DIM_REGION',
      'DIM_PRODUCT',
      'DIM_CUSTOMER',
      'ORDER_CHANGE_LOG',
      'EMAIL_PARSED'
  )
ORDER BY TABLE_NAME;

-- Check for duplicate current customer versions.
SELECT CUSTOMER_ID, COUNT(*) AS CURRENT_VERSION_COUNT
FROM ECOM.CORE.DIM_CUSTOMER
WHERE IS_CURRENT = TRUE
GROUP BY CUSTOMER_ID
HAVING COUNT(*) > 1;

-- Check SCD2 validity intervals.
SELECT CUSTOMER_ID, VALID_FROM, VALID_TO, IS_CURRENT
FROM ECOM.CORE.DIM_CUSTOMER
WHERE VALID_FROM IS NULL
   OR VALID_TO IS NULL
   OR VALID_FROM >= VALID_TO
ORDER BY CUSTOMER_ID, VALID_FROM;

-- IMPORTANT:
-- Tasks are created suspended. Do not resume them until File 02 has been
-- reviewed and File 05 start/test commands have been updated.
