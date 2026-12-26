CREATE OR REFRESH STREAMING TABLE prices (
  CONSTRAINT appid_present      EXPECT (appid IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT price_not_negative EXPECT (current_price>=0 or current_price is null),
  CONSTRAINT valid_price_status EXPECT (price_status IN ('fetch_failed','unreleased','free','priced','unpriced')) ON VIOLATION FAIL UPDATE
)
CLUSTER BY (appid)
AS
WITH parsed AS (
  SELECT
    appid,
    CAST(collected_at AS TIMESTAMP)                          AS collected_at,
    source_file,
    obs_date,
    response_json:success = 'true'                           AS fetch_ok,
    response_json:data.name                                  AS app_name,
    response_json:data.type                                  AS app_type,
    response_json:data.is_free = 'true'                      AS is_free,
    response_json:data.release_date.coming_soon = 'true'     AS coming_soon,
    response_json:data.release_date.date                     AS release_date_raw,
    response_json:data.price_overview.initial::int           AS initial_cents,
    response_json:data.price_overview.final::int             AS final_cents,
    response_json:data.price_overview.discount_percent::int  AS discount_percent,
    response_json:data.price_overview.currency               AS currency
  FROM STREAM(raw_prices)
)
SELECT
  appid, collected_at, source_file, app_name, app_type,
  CASE
    WHEN NOT fetch_ok            THEN 'fetch_failed'
    WHEN coming_soon             THEN 'unreleased'
    WHEN is_free                 THEN 'free'
    WHEN final_cents IS NOT NULL THEN 'priced'
    ELSE 'unpriced'
  END                                          AS price_status,
  CAST(initial_cents / 100.0 AS DECIMAL(10,2)) AS list_price,
  CAST(final_cents / 100.0 AS DECIMAL(10,2))   AS current_price,
  COALESCE(discount_percent, 0)                AS discount_percent,
  currency, release_date_raw, obs_date
FROM parsed;