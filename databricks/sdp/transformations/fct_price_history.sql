-- Like steam.gold.fct_price_history

CREATE OR REFRESH MATERIALIZED VIEW fct_price_history (
  CONSTRAINT valid_range EXPECT (valid_to IS NULL OR valid_from < valid_to) ON VIOLATION FAIL UPDATE
)
AS
WITH obs AS (
  SELECT appid, price_status, list_price, current_price, discount_percent, collected_at,
         LAG(current_price)    OVER (PARTITION BY appid ORDER BY collected_at) AS prev_price,
         LAG(discount_percent) OVER (PARTITION BY appid ORDER BY collected_at) AS prev_disc,
         LAG(price_status)     OVER (PARTITION BY appid ORDER BY collected_at) AS prev_status
  FROM prices
  WHERE price_status != 'fetch_failed'
),
flagged AS (
  SELECT *,
         prev_status IS NULL
         OR prev_price  IS DISTINCT FROM current_price
         OR prev_disc   IS DISTINCT FROM discount_percent
         OR prev_status IS DISTINCT FROM price_status AS is_new_version
  FROM obs
)
SELECT appid, price_status, list_price, current_price, discount_percent,
       collected_at AS valid_from,
       LEAD(collected_at) OVER (PARTITION BY appid ORDER BY collected_at) AS valid_to
FROM flagged
WHERE is_new_version;