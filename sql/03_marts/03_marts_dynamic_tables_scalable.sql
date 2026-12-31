-- ============================================================
-- 03_MARTS_DYNAMIC_TABLES.SQL
-- Scalable MART layer: facts, aggregates and analytical views.
--
-- Prerequisites:
--   01_setup_ingest_scalable.sql completed
--   02_core_scd_scalable.sql completed
--
-- This script creates/replaces Dynamic Tables and a standard view.
-- Dynamic Tables refresh automatically according to TARGET_LAG.
-- ============================================================

USE DATABASE ECOM;
USE SCHEMA ECOM.MART;

-- ------------------------------------------------------------
-- 1. SALES FACT
-- ------------------------------------------------------------
-- Uses RAW orders and order_items, with the SCD2 customer dimension.
-- TRY_TO_* protects the transformation from malformed source values.
-- Deduplication selects the latest order image per ORDER_ID.
--
-- TARGET_LAG = DOWNSTREAM allows Snowflake to coordinate refreshes
-- with downstream MART tables rather than forcing an independent cadence.

CREATE OR REPLACE DYNAMIC TABLE ECOM.MART.FACT_SALES
    TARGET_LAG = DOWNSTREAM
    WAREHOUSE = ECOM_TRANSFORM_WH
AS
WITH LATEST_ORDERS AS (
    SELECT
        ORDER_ID,
        SESSION_ID,
        CUSTOMER_ID,
        TRY_TO_TIMESTAMP_NTZ(ORDER_TS) AS ORDER_TS,
        ORDER_STATUS,
        PAYMENT_METHOD,
        TRY_TO_TIMESTAMP_NTZ(UPDATED_AT) AS UPDATED_AT
    FROM ECOM.RAW.ORDERS
    WHERE ORDER_ID IS NOT NULL
      AND TRY_TO_TIMESTAMP_NTZ(ORDER_TS) IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY ORDER_ID
        ORDER BY
            TRY_TO_TIMESTAMP_NTZ(UPDATED_AT) DESC NULLS LAST,
            _LOADED_AT DESC,
            _FILE DESC,
            _FILE_ROW_NUMBER DESC
    ) = 1
),
VALID_ORDER_ITEMS AS (
    SELECT
        ORDER_ID,
        LINE_NO,
        PRODUCT_ID,
        TRY_TO_NUMBER(QUANTITY, 12, 0) AS QUANTITY,
        TRY_TO_NUMBER(UNIT_PRICE, 12, 2) AS UNIT_PRICE,
        COALESCE(TRY_TO_NUMBER(DISCOUNT_AMOUNT, 12, 2), 0) AS DISCOUNT_AMOUNT
    FROM ECOM.RAW.ORDER_ITEMS
    WHERE ORDER_ID IS NOT NULL
      AND TRY_TO_NUMBER(QUANTITY, 12, 0) IS NOT NULL
      AND TRY_TO_NUMBER(UNIT_PRICE, 12, 2) IS NOT NULL
)
SELECT
    O.ORDER_ID,
    I.LINE_NO::INT AS LINE_NO,
    O.ORDER_TS,
    O.ORDER_STATUS,
    O.PAYMENT_METHOD,
    C.CUSTOMER_SK,
    O.CUSTOMER_ID,
    I.PRODUCT_ID,
    C.REGION_ID,
    I.QUANTITY::INT AS QUANTITY,
    I.UNIT_PRICE::NUMBER(12,2) AS UNIT_PRICE,
    I.DISCOUNT_AMOUNT::NUMBER(12,2) AS DISCOUNT_AMOUNT,
    (
        I.QUANTITY * I.UNIT_PRICE - I.DISCOUNT_AMOUNT
    )::NUMBER(18,2) AS NET_SALES
FROM LATEST_ORDERS O
JOIN VALID_ORDER_ITEMS I
  ON I.ORDER_ID = O.ORDER_ID
JOIN ECOM.CORE.DIM_CUSTOMER C
  ON C.CUSTOMER_ID = O.CUSTOMER_ID
 AND O.ORDER_TS >= C.VALID_FROM
 AND O.ORDER_TS < C.VALID_TO;

-- ------------------------------------------------------------
-- 2. SESSION FACT
-- ------------------------------------------------------------
-- Aggregates clickstream events into one row per session.
-- Event timestamps are safely parsed. Invalid event timestamps do not
-- contribute to the session start timestamp.

CREATE OR REPLACE DYNAMIC TABLE ECOM.MART.FACT_SESSION
    TARGET_LAG = DOWNSTREAM
    WAREHOUSE = ECOM_TRANSFORM_WH
AS
SELECT
    V:session_id::STRING AS SESSION_ID,
    MIN(TRY_TO_TIMESTAMP_NTZ(V:event_ts::STRING)) AS SESSION_START,
    MAX(V:device.type::STRING) AS DEVICE_TYPE,
    MAX(V:customer_id::STRING) AS CUSTOMER_ID,
    BOOLOR_AGG(V:event_type::STRING = 'browse') AS BROWSED,
    BOOLOR_AGG(V:event_type::STRING = 'sign_in') AS SIGNED_IN,
    BOOLOR_AGG(V:event_type::STRING = 'details_entered') AS DETAILS_ENTERED,
    BOOLOR_AGG(V:event_type::STRING = 'search') AS SEARCHED,
    BOOLOR_AGG(V:event_type::STRING = 'add_to_cart') AS ADDED_TO_CART,
    BOOLOR_AGG(V:event_type::STRING = 'purchase') AS PURCHASED,
    COUNT(*) AS EVENT_COUNT
FROM ECOM.RAW.CLICKSTREAM
WHERE V:session_id IS NOT NULL
GROUP BY V:session_id::STRING;

-- ------------------------------------------------------------
-- 3. DAILY FUNNEL KPI
-- ------------------------------------------------------------

CREATE OR REPLACE DYNAMIC TABLE ECOM.MART.KPI_FUNNEL_DAILY
    TARGET_LAG = '15 MINUTES'
    WAREHOUSE = ECOM_TRANSFORM_WH
AS
SELECT
    SESSION_START::DATE AS DAY,
    COUNT(*) AS SESSIONS,
    COUNT_IF(SIGNED_IN) AS SIGNED_IN,
    COUNT_IF(SEARCHED) AS SEARCHED,
    COUNT_IF(ADDED_TO_CART) AS CARTS,
    COUNT_IF(PURCHASED) AS PURCHASES,
    DIV0(COUNT_IF(ADDED_TO_CART), COUNT(*)) AS ADD_TO_CART_RATE,
    DIV0(COUNT_IF(PURCHASED), COUNT(*)) AS PURCHASE_CONVERSION_RATE
FROM ECOM.MART.FACT_SESSION
WHERE SESSION_START IS NOT NULL
GROUP BY SESSION_START::DATE;

-- ------------------------------------------------------------
-- 4. DAILY SIGN-IN KPI
-- ------------------------------------------------------------

CREATE OR REPLACE DYNAMIC TABLE ECOM.MART.KPI_SIGNIN_DAILY
    TARGET_LAG = '15 MINUTES'
    WAREHOUSE = ECOM_TRANSFORM_WH
AS
SELECT
    TRY_TO_TIMESTAMP_NTZ(ATTEMPT_TS)::DATE AS DAY,
    COUNT(*) AS ATTEMPTS,
    COUNT_IF(UPPER(SUCCESS) = 'Y') AS SUCCESSFUL_ATTEMPTS,
    COUNT_IF(UPPER(SUCCESS) <> 'Y' OR SUCCESS IS NULL) AS FAILED_ATTEMPTS,
    DIV0(COUNT_IF(UPPER(SUCCESS) = 'Y'), COUNT(*)) AS SIGNIN_SUCCESS_RATE
FROM ECOM.RAW.LOGIN_ATTEMPTS
WHERE TRY_TO_TIMESTAMP_NTZ(ATTEMPT_TS) IS NOT NULL
GROUP BY TRY_TO_TIMESTAMP_NTZ(ATTEMPT_TS)::DATE;

-- ------------------------------------------------------------
-- 5. SALES BY REGION KPI
-- ------------------------------------------------------------
-- Depends on FACT_SALES and DIM_REGION.
-- TARGET_LAG = DOWNSTREAM lets downstream consumers determine freshness.

CREATE OR REPLACE DYNAMIC TABLE ECOM.MART.KPI_SALES_REGION
    TARGET_LAG = '15 MINUTES'
    WAREHOUSE = ECOM_TRANSFORM_WH
AS
SELECT
    F.ORDER_TS::DATE AS DAY,
    F.REGION_ID,
    R.REGION_NAME,
    COUNT(DISTINCT F.ORDER_ID) AS ORDERS,
    SUM(F.QUANTITY) AS UNITS,
    SUM(F.NET_SALES) AS NET_SALES
FROM ECOM.MART.FACT_SALES F
LEFT JOIN ECOM.CORE.DIM_REGION R
  ON R.REGION_ID = F.REGION_ID
WHERE F.ORDER_TS IS NOT NULL
GROUP BY
    F.ORDER_TS::DATE,
    F.REGION_ID,
    R.REGION_NAME;

-- ------------------------------------------------------------
-- 6. INVENTORY AVAILABILITY KPI
-- ------------------------------------------------------------

CREATE OR REPLACE DYNAMIC TABLE ECOM.MART.KPI_AVAILABILITY
    TARGET_LAG = '1 HOUR'
    WAREHOUSE = ECOM_TRANSFORM_WH
AS
SELECT
    TRY_TO_DATE(SNAPSHOT_DATE) AS DAY,
    REGION_ID,
    COUNT_IF(TRY_TO_NUMBER(STOCK_QTY) > 0) AS AVAILABLE_PRODUCTS,
    COUNT_IF(TRY_TO_NUMBER(STOCK_QTY) = 0) AS OUT_OF_STOCK,
    SUM(TRY_TO_NUMBER(STOCK_QTY)) AS STOCK_UNITS
FROM ECOM.RAW.INVENTORY
WHERE TRY_TO_DATE(SNAPSHOT_DATE) IS NOT NULL
GROUP BY
    TRY_TO_DATE(SNAPSHOT_DATE),
    REGION_ID;

-- ------------------------------------------------------------
-- 7. REVIEW SENTIMENT
-- ------------------------------------------------------------
-- AI_SENTIMENT may incur Snowflake Cortex AI credits.
-- Target lag is deliberately relaxed to reduce unnecessary refreshes.
-- Confirm Cortex availability and account/region support before relying
-- on this table in production.

CREATE OR REPLACE DYNAMIC TABLE ECOM.MART.REVIEW_INSIGHTS
    TARGET_LAG = '1 HOUR'
    WAREHOUSE = ECOM_TRANSFORM_WH
AS
SELECT
    V:review_id::STRING AS REVIEW_ID,
    V:product_id::STRING AS PRODUCT_ID,
    TRY_TO_NUMBER(V:rating::STRING)::INT AS RATING,
    V:review_text::STRING AS REVIEW_TEXT,
    AI_SENTIMENT(V:review_text::STRING) AS SENTIMENT
FROM ECOM.RAW.REVIEWS
WHERE V:review_text IS NOT NULL;

-- ------------------------------------------------------------
-- 8. SUPPORT CHAT VIEW
-- ------------------------------------------------------------
-- Standard view: no separate stored copy or refresh warehouse.
-- LATERAL FLATTEN expands each message in the messages array.

CREATE OR REPLACE VIEW ECOM.MART.CHAT_MESSAGES AS
SELECT
    V:ticket_id::STRING AS TICKET_ID,
    V:order_id::STRING AS ORDER_ID,
    M.INDEX AS MSG_NO,
    M.VALUE:from::STRING AS SENDER,
    M.VALUE:text::STRING AS MESSAGE
FROM ECOM.RAW.SUPPORT_CHATS,
LATERAL FLATTEN(INPUT => V:messages) M;

-- ------------------------------------------------------------
-- 9. VALIDATION
-- ------------------------------------------------------------

SHOW DYNAMIC TABLES IN SCHEMA ECOM.MART;

SELECT *
FROM ECOM.MART.FACT_SALES
LIMIT 20;

SELECT *
FROM ECOM.MART.KPI_SALES_REGION
ORDER BY DAY DESC
LIMIT 20;

SELECT *
FROM ECOM.MART.KPI_FUNNEL_DAILY
ORDER BY DAY DESC
LIMIT 20;

-- Dynamic Table refresh history (last 24 hours).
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
        NAME => 'ECOM.MART.FACT_SALES',
        DATA_TIMESTAMP_START => DATEADD('HOUR', -24, CURRENT_TIMESTAMP())
    )
)
ORDER BY REFRESH_START_TIME DESC;

-- IMPORTANT:
-- 1. Dynamic Tables refresh automatically after creation, subject to
--    upstream dependencies and target lag.
-- 2. They use ECOM_TRANSFORM_WH, not ECOM_INGEST_WH or ECOM_BI_WH.
-- 3. File 04 applies governance policies after this file.
-- 4. Do not add CLUSTER BY by default. Consider it only after query
--    profile and clustering-depth measurements justify the cost.
