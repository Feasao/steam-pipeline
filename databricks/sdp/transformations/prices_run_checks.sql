-- Alarms for duplicate keys and unpriced amount which would indicate an abnormal responce

CREATE OR REFRESH MATERIALIZED VIEW prices_run_checks (
  CONSTRAINT no_duplicate_keys EXPECT (row_count = app_count) ON VIOLATION FAIL UPDATE,
  CONSTRAINT unpriced_share_normal EXPECT (unpriced_count <= 0.10 * row_count) ON VIOLATION FAIL UPDATE
)
AS SELECT
  collected_at,
  count(*)                              AS row_count,
  count(DISTINCT appid)                 AS app_count,
  count_if(price_status = 'unpriced')   AS unpriced_count
FROM prices
GROUP BY collected_at;