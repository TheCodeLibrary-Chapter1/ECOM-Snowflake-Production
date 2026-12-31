-- ============================================================
-- 05_START_AND_TEST.SQL
-- Start, validate and monitor the scalable ECOM pipeline.
--
-- Prerequisites:
--   01_setup_ingest_scalable.sql
--   02_core_scd_scalable.sql
--   03_marts_dynamic_tables_scalable.sql
--   04_governance_scalable.sql
--
-- Storage assumption:
--   Files are uploaded to the Snowflake internal stage:
--     @ECOM.RAW.LANDING
--
-- Expected folder/file examples:
--   regions/regions.csv
--   customers/customers.csv
--   products/products.csv
--   orders/orders.csv
--   order_items/order_items.csv
--   login_attempts/login_attempts.csv
--   inventory/inventory.csv
--   clickstream/clickstream.json
--   reviews/reviews.json
--   support_chats/support_chats.json
--   emails/example.txt
--
-- IMPORTANT:
--   This script creates the scheduled loader and resumes the tasks.
--   Review the COPY column mappings and source file layouts before running.
-- ============================================================

USE DATABASE ECOM;
USE WAREHOUSE ECOM_INGEST_WH;
USE SCHEMA ECOM.RAW;

-- ------------------------------------------------------------
-- 1. CREATE THE FILE LOADER TASK
-- ------------------------------------------------------------
-- Explicit target column lists keep the COPY mappings stable.
-- Metadata columns are populated for lineage and troubleshooting.
-- Snowflake's COPY load history prevents already-loaded files from
-- being loaded again under the normal load-history retention rules.
--
-- PATTERN expressions below expect the named file in the matching folder.
-- Adjust the patterns if your uploaded filenames differ.


CREATE OR REPLACE TASK ECOM.RAW.LOAD_FILES
    WAREHOUSE = ECOM_INGEST_WH
    SCHEDULE = '5 MINUTE'
    ALLOW_OVERLAPPING_EXECUTION = FALSE
AS
BEGIN
    -- Refresh stage directory metadata. This is needed for the stage
    -- directory stream used by T_EMAIL to discover newly uploaded files.
    ALTER STAGE ECOM.RAW.LANDING REFRESH;

    COPY INTO ECOM.RAW.REGIONS (
        REGION_ID, REGION_NAME, _FILE, _LOADED_AT,
        _FILE_ROW_NUMBER, _FILE_CONTENT_KEY
    )
    FROM (
        SELECT
            $1, $2,
            METADATA$FILENAME,
            CURRENT_TIMESTAMP()::TIMESTAMP_NTZ,
            METADATA$FILE_ROW_NUMBER,
            METADATA$FILE_CONTENT_KEY
        FROM @ECOM.RAW.LANDING
    )
    PATTERN = '.*regions/[^/]+[.]csv([.]gz)?'
    FILE_FORMAT = (FORMAT_NAME = ECOM.RAW.CSV_FF)
    ON_ERROR = 'ABORT_STATEMENT';



    COPY INTO ECOM.RAW.CUSTOMERS (
        CUSTOMER_ID, FIRST_NAME, LAST_NAME, EMAIL, PHONE,
        DATE_OF_BIRTH, GOV_ID_FAKE, ADDRESS, CITY, STATE,
        REGION_ID, LOYALTY_TIER, UPDATED_AT,
        _FILE, _LOADED_AT, _FILE_ROW_NUMBER, _FILE_CONTENT_KEY
    )
    FROM (
        SELECT
            $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13,
            METADATA$FILENAME,
            CURRENT_TIMESTAMP()::TIMESTAMP_NTZ,
            METADATA$FILE_ROW_NUMBER,
            METADATA$FILE_CONTENT_KEY
        FROM @ECOM.RAW.LANDING
    )
    PATTERN = '.*customers/[^/]+[.]csv([.]gz)?'
    FILE_FORMAT = (FORMAT_NAME = ECOM.RAW.CSV_FF)
    ON_ERROR = 'ABORT_STATEMENT';

    COPY INTO ECOM.RAW.PRODUCTS (
        PRODUCT_ID, PRODUCT_NAME, CATEGORY, BRAND,
        UNIT_PRICE, UNIT_COST, IS_ACTIVE, UPDATED_AT,
        _FILE, _LOADED_AT, _FILE_ROW_NUMBER, _FILE_CONTENT_KEY
    )
    FROM (
        SELECT
            $1, $2, $3, $4, $5, $6, $7, $8,
            METADATA$FILENAME,
            CURRENT_TIMESTAMP()::TIMESTAMP_NTZ,
            METADATA$FILE_ROW_NUMBER,
            METADATA$FILE_CONTENT_KEY
        FROM @ECOM.RAW.LANDING
    )
    PATTERN = '.*products/[^/]+[.]csv([.]gz)?'
    FILE_FORMAT = (FORMAT_NAME = ECOM.RAW.CSV_FF)
    ON_ERROR = 'ABORT_STATEMENT';

    COPY INTO ECOM.RAW.ORDERS (
        ORDER_ID, SESSION_ID, CUSTOMER_ID, ORDER_TS,
        ORDER_STATUS, PAYMENT_METHOD, UPDATED_AT,
        _FILE, _LOADED_AT, _FILE_ROW_NUMBER, _FILE_CONTENT_KEY
    )
    FROM (
        SELECT
            $1, $2, $3, $4, $5, $6, $7,
            METADATA$FILENAME,
            CURRENT_TIMESTAMP()::TIMESTAMP_NTZ,
            METADATA$FILE_ROW_NUMBER,
            METADATA$FILE_CONTENT_KEY
        FROM @ECOM.RAW.LANDING
    )
    PATTERN = '.*orders/[^/]+[.]csv([.]gz)?'
    FILE_FORMAT = (FORMAT_NAME = ECOM.RAW.CSV_FF)
    ON_ERROR = 'ABORT_STATEMENT';

    COPY INTO ECOM.RAW.ORDER_ITEMS (
        ORDER_ID, LINE_NO, PRODUCT_ID, QUANTITY,
        UNIT_PRICE, DISCOUNT_AMOUNT,
        _FILE, _LOADED_AT, _FILE_ROW_NUMBER, _FILE_CONTENT_KEY
    )
    FROM (
        SELECT
            $1, $2, $3, $4, $5, $6,
            METADATA$FILENAME,
            CURRENT_TIMESTAMP()::TIMESTAMP_NTZ,
            METADATA$FILE_ROW_NUMBER,
            METADATA$FILE_CONTENT_KEY
        FROM @ECOM.RAW.LANDING
    )
    PATTERN = '.*order_items/[^/]+[.]csv([.]gz)?'
    FILE_FORMAT = (FORMAT_NAME = ECOM.RAW.CSV_FF)
    ON_ERROR = 'ABORT_STATEMENT';

    COPY INTO ECOM.RAW.LOGIN_ATTEMPTS (
        LOGIN_ID, SESSION_ID, CUSTOMER_ID, ATTEMPT_TS,
        SUCCESS, FAILURE_REASON,
        _FILE, _LOADED_AT, _FILE_ROW_NUMBER, _FILE_CONTENT_KEY
    )
    FROM (
        SELECT
            $1, $2, $3, $4, $5, $6,
            METADATA$FILENAME,
            CURRENT_TIMESTAMP()::TIMESTAMP_NTZ,
            METADATA$FILE_ROW_NUMBER,
            METADATA$FILE_CONTENT_KEY
        FROM @ECOM.RAW.LANDING
    )
    PATTERN = '.*login_attempts/[^/]+[.]csv([.]gz)?'
    FILE_FORMAT = (FORMAT_NAME = ECOM.RAW.CSV_FF)
    ON_ERROR = 'ABORT_STATEMENT';

    COPY INTO ECOM.RAW.INVENTORY (
        SNAPSHOT_DATE, PRODUCT_ID, REGION_ID, STOCK_QTY,
        _FILE, _LOADED_AT, _FILE_ROW_NUMBER, _FILE_CONTENT_KEY
    )
    FROM (
        SELECT
            $1, $2, $3, $4,
            METADATA$FILENAME,
            CURRENT_TIMESTAMP()::TIMESTAMP_NTZ,
            METADATA$FILE_ROW_NUMBER,
            METADATA$FILE_CONTENT_KEY
        FROM @ECOM.RAW.LANDING
    )
    PATTERN = '.*inventory/[^/]+[.]csv([.]gz)?'
    FILE_FORMAT = (FORMAT_NAME = ECOM.RAW.CSV_FF)
    ON_ERROR = 'ABORT_STATEMENT';

    COPY INTO ECOM.RAW.CLICKSTREAM (
        V, _FILE, _LOADED_AT, _FILE_ROW_NUMBER, _FILE_CONTENT_KEY
    )
    FROM (
        SELECT
            $1,
            METADATA$FILENAME,
            CURRENT_TIMESTAMP()::TIMESTAMP_NTZ,
            METADATA$FILE_ROW_NUMBER,
            METADATA$FILE_CONTENT_KEY
        FROM @ECOM.RAW.LANDING
    )
    PATTERN = '.*clickstream/[^/]+[.]json([.]gz)?'
    FILE_FORMAT = (FORMAT_NAME = ECOM.RAW.JSON_FF)
    ON_ERROR = 'ABORT_STATEMENT';

    COPY INTO ECOM.RAW.REVIEWS (
        V, _FILE, _LOADED_AT, _FILE_ROW_NUMBER, _FILE_CONTENT_KEY
    )
    FROM (
        SELECT
            $1,
            METADATA$FILENAME,
            CURRENT_TIMESTAMP()::TIMESTAMP_NTZ,
            METADATA$FILE_ROW_NUMBER,
            METADATA$FILE_CONTENT_KEY
        FROM @ECOM.RAW.LANDING
    )
    PATTERN = '.*reviews/[^/]+[.]json([.]gz)?'
    FILE_FORMAT = (FORMAT_NAME = ECOM.RAW.JSON_FF)
    ON_ERROR = 'ABORT_STATEMENT';

    COPY INTO ECOM.RAW.SUPPORT_CHATS (
        V, _FILE, _LOADED_AT, _FILE_ROW_NUMBER, _FILE_CONTENT_KEY
    )
    FROM (
        SELECT
            $1,
            METADATA$FILENAME,
            CURRENT_TIMESTAMP()::TIMESTAMP_NTZ,
            METADATA$FILE_ROW_NUMBER,
            METADATA$FILE_CONTENT_KEY
        FROM @ECOM.RAW.LANDING
    )
    PATTERN = '.*support_chats/[^/]+[.]json([.]gz)?'
    FILE_FORMAT = (FORMAT_NAME = ECOM.RAW.JSON_FF)
    ON_ERROR = 'ABORT_STATEMENT';
END;

-- ------------------------------------------------------------
-- 2. INSPECT THE STAGE BEFORE STARTING
-- ------------------------------------------------------------

LIST @ECOM.RAW.LANDING;

-- Refresh directory metadata so the stage stream can detect existing
-- uploaded files. This does not load data into the RAW tables.
ALTER STAGE ECOM.RAW.LANDING REFRESH;

-- ------------------------------------------------------------
-- 3. RESUME PROCESSING TASKS
-- ------------------------------------------------------------
-- Resume stream consumers before the scheduled loader so they are ready
-- when new rows arrive in the streams.
-- Dynamic Tables refresh independently according to their target lag.

ALTER TASK ECOM.RAW.T_PRODUCT RESUME;
ALTER TASK ECOM.RAW.T_CUSTOMER RESUME;
ALTER TASK ECOM.RAW.T_ORDER_CAPTURE RESUME;
ALTER TASK ECOM.RAW.T_EMAIL RESUME;
ALTER TASK ECOM.RAW.T_REGION RESUME;
ALTER TASK ECOM.RAW.LOAD_FILES RESUME;

-- ------------------------------------------------------------
-- 4. RUN AN INITIAL LOAD
-- ------------------------------------------------------------
-- This executes the loader immediately once. The task will then continue
-- on its five-minute schedule. If there are no files, COPY reports no load.

EXECUTE TASK ECOM.RAW.LOAD_FILES;

-- Allow time for stream-triggered tasks and Dynamic Tables to process.
-- Check TASK_HISTORY and DYNAMIC_TABLE_REFRESH_HISTORY rather than
-- assuming downstream processing has completed immediately.

-- ------------------------------------------------------------
-- 5. INGESTION VALIDATION
-- ------------------------------------------------------------

SELECT 'REGIONS' AS TABLE_NAME, COUNT(*) AS ROW_COUNT
FROM ECOM.RAW.REGIONS
UNION ALL
SELECT 'CUSTOMERS', COUNT(*) FROM ECOM.RAW.CUSTOMERS
UNION ALL
SELECT 'PRODUCTS', COUNT(*) FROM ECOM.RAW.PRODUCTS
UNION ALL
SELECT 'ORDERS', COUNT(*) FROM ECOM.RAW.ORDERS
UNION ALL
SELECT 'ORDER_ITEMS', COUNT(*) FROM ECOM.RAW.ORDER_ITEMS
UNION ALL
SELECT 'LOGIN_ATTEMPTS', COUNT(*) FROM ECOM.RAW.LOGIN_ATTEMPTS
UNION ALL
SELECT 'INVENTORY', COUNT(*) FROM ECOM.RAW.INVENTORY
UNION ALL
SELECT 'CLICKSTREAM', COUNT(*) FROM ECOM.RAW.CLICKSTREAM
UNION ALL
SELECT 'REVIEWS', COUNT(*) FROM ECOM.RAW.REVIEWS
UNION ALL
SELECT 'SUPPORT_CHATS', COUNT(*) FROM ECOM.RAW.SUPPORT_CHATS
ORDER BY TABLE_NAME;

-- Recent files and load metadata.
SELECT
    _FILE,
    COUNT(*) AS ROWS_LOADED,
    MIN(_LOADED_AT) AS FIRST_LOADED_AT,
    MAX(_LOADED_AT) AS LAST_LOADED_AT
FROM ECOM.RAW.ORDERS
GROUP BY _FILE
ORDER BY LAST_LOADED_AT DESC;

-- ------------------------------------------------------------
-- 6. TASK MONITORING
-- ------------------------------------------------------------

SELECT
    NAME,
    STATE,
    SCHEDULED_TIME,
    QUERY_START_TIME,
    COMPLETED_TIME,
    ERROR_CODE,
    ERROR_MESSAGE
FROM TABLE(
    ECOM.INFORMATION_SCHEMA.TASK_HISTORY(
        SCHEDULED_TIME_RANGE_START => DATEADD('HOUR', -24, CURRENT_TIMESTAMP())
    )
)
ORDER BY SCHEDULED_TIME DESC;

-- Task configuration and state.
SHOW TASKS IN SCHEMA ECOM.RAW;

-- ------------------------------------------------------------
-- 7. STREAM HEALTH
-- ------------------------------------------------------------

SHOW STREAMS IN SCHEMA ECOM.RAW;

-- Inspect stream staleness and offsets.
SELECT
    TABLE_NAME,
    NAME,
    TYPE,
    MODE,
    STALE,
    STALE_AFTER
FROM ECOM.INFORMATION_SCHEMA.STREAMS
WHERE TABLE_SCHEMA = 'RAW'
ORDER BY NAME;

-- ------------------------------------------------------------
-- 8. DYNAMIC TABLE MONITORING
-- ------------------------------------------------------------

SHOW DYNAMIC TABLES IN SCHEMA ECOM.MART;

SELECT
    NAME,
    REFRESH_ACTION,
    REFRESH_TRIGGER,
    STATE,
    DATA_TIMESTAMP,
    REFRESH_START_TIME,
    REFRESH_END_TIME,
    ERROR_CODE,
    ERROR_MESSAGE
FROM TABLE(
    ECOM.INFORMATION_SCHEMA.DYNAMIC_TABLE_REFRESH_HISTORY(
        DATA_TIMESTAMP_START => DATEADD('HOUR', -24, CURRENT_TIMESTAMP())
    )
)
ORDER BY REFRESH_START_TIME DESC;

-- ------------------------------------------------------------
-- 9. BUSINESS OUTPUT VALIDATION
-- ------------------------------------------------------------

SELECT *
FROM ECOM.MART.KPI_SALES_REGION
ORDER BY DAY DESC
LIMIT 50;

SELECT *
FROM ECOM.MART.KPI_FUNNEL_DAILY
ORDER BY DAY DESC
LIMIT 50;

SELECT *
FROM ECOM.MART.KPI_SIGNIN_DAILY
ORDER BY DAY DESC
LIMIT 50;

SELECT *
FROM ECOM.MART.KPI_AVAILABILITY
ORDER BY DAY DESC
LIMIT 50;

-- Check SCD2 customers with more than one historical version.
SELECT
    CUSTOMER_ID,
    COUNT(*) AS VERSION_COUNT,
    COUNT_IF(IS_CURRENT) AS CURRENT_VERSION_COUNT
FROM ECOM.CORE.DIM_CUSTOMER
GROUP BY CUSTOMER_ID
HAVING COUNT(*) > 1
ORDER BY CUSTOMER_ID;

-- ------------------------------------------------------------
-- 10. OPERATIONS / COST CONTROL
-- ------------------------------------------------------------
-- Suspend the scheduled loader when you intentionally stop ingestion.
-- Suspend individual stream tasks if you need to pause transformations.
--
-- ALTER TASK ECOM.RAW.LOAD_FILES SUSPEND;
-- ALTER TASK ECOM.RAW.T_PRODUCT SUSPEND;
-- ALTER TASK ECOM.RAW.T_CUSTOMER SUSPEND;
-- ALTER TASK ECOM.RAW.T_ORDER_CAPTURE SUSPEND;
-- ALTER TASK ECOM.RAW.T_EMAIL SUSPEND;
-- ALTER TASK ECOM.RAW.T_REGION SUSPEND;
--
-- Dynamic Tables can be suspended separately when appropriate:
-- ALTER DYNAMIC TABLE ECOM.MART.REVIEW_INSIGHTS SUSPEND;
--
-- Resume when ready:
-- ALTER DYNAMIC TABLE ECOM.MART.REVIEW_INSIGHTS RESUME;

-- ============================================================
-- OPERATIONAL NOTES
-- ============================================================
-- 1. This script assumes each source file has the exact column order
--    represented in the COPY SELECT lists and one header row.
-- 2. The folder patterns are examples; adjust them to your stage layout.
-- 3. COPY INTO load history is not an unlimited exactly-once guarantee.
--    Re-uploading files under new names can load duplicate business rows.
-- 4. The stage stream used by T_EMAIL relies on directory metadata refresh.
--    This script refreshes the directory before loading.
-- 5. Stream-triggered tasks run asynchronously after their streams contain
--    data. Check TASK_HISTORY for their actual execution status.
-- 6. Dynamic Tables refresh independently; inspect refresh history.
-- 7. For production, add an operational run log, rejected-row capture,
--    notifications and explicit replay/backfill procedures.
-- 8. When moving to an external stage later, replace the internal stage
--    definition and configure storage integration/event notifications.
-- ============================================================
