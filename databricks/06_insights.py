# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC ## Insights tables for the dashboard
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SET TIME ZONE 'UTC';

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Collection health per run
# MAGIC CREATE OR REPLACE TABLE steam.gold.insights_collection_runs AS
# MAGIC WITH runs AS (
# MAGIC   SELECT
# MAGIC     collected_at                                                            AS run_at,
# MAGIC     to_date(collected_at)                                                   AS run_day,
# MAGIC     count(DISTINCT appid)                                                   AS attempted_apps,
# MAGIC     count(DISTINCT CASE WHEN price_status != 'fetch_failed' THEN appid END) AS success_apps
# MAGIC   FROM steam.silver.prices
# MAGIC   WHERE collected_at >= '2026-09-09' --Thats the date the number of apps was finalised
# MAGIC   GROUP BY collected_at
# MAGIC ),
# MAGIC with_share AS (
# MAGIC   SELECT *, round(success_apps / attempted_apps, 4) AS success_share
# MAGIC   FROM runs
# MAGIC ),
# MAGIC with_baseline AS (
# MAGIC   SELECT
# MAGIC     *,
# MAGIC     avg(success_share) OVER w AS prev7_avg_share,
# MAGIC     count(*)           OVER w AS prev7_runs
# MAGIC   FROM with_share
# MAGIC   WINDOW w AS (ORDER BY run_at ROWS BETWEEN 7 PRECEDING AND 1 PRECEDING)
# MAGIC )
# MAGIC SELECT
# MAGIC   *,
# MAGIC   CASE
# MAGIC     WHEN prev7_runs < 7 THEN NULL
# MAGIC     WHEN success_share < 0.8 * prev7_avg_share THEN true
# MAGIC     ELSE false
# MAGIC   END AS below_baseline
# MAGIC FROM with_baseline

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE steam.gold.insights_discount_runs AS
# MAGIC WITH daily AS (
# MAGIC   -- This counts the latest successful observation
# MAGIC   SELECT appid, to_date(collected_at) AS price_day, app_name, list_price, current_price, discount_percent
# MAGIC   FROM steam.silver.prices
# MAGIC   WHERE collected_at >= '2026-09-09'
# MAGIC     AND price_status != 'fetch_failed'
# MAGIC   QUALIFY row_number() OVER (PARTITION BY appid, to_date(collected_at) ORDER BY collected_at DESC) = 1
# MAGIC ),
# MAGIC islands AS (
# MAGIC   -- Run key is the full price days seen so far
# MAGIC   SELECT *, count_if(discount_percent = 0) OVER (PARTITION BY appid ORDER BY price_day) AS run_key
# MAGIC   FROM daily
# MAGIC ),
# MAGIC bounds AS (
# MAGIC   SELECT min(price_day) AS first_day, max(price_day) AS last_day FROM daily
# MAGIC ),
# MAGIC runs AS (
# MAGIC   SELECT
# MAGIC     appid,
# MAGIC     run_key,
# MAGIC     max(app_name)                                          FILTER (WHERE discount_percent > 0) AS app_name,
# MAGIC     min(price_day)                                         FILTER (WHERE discount_percent > 0) AS start_day,
# MAGIC     max(price_day)                                         FILTER (WHERE discount_percent > 0) AS end_day,
# MAGIC     count_if(discount_percent > 0)                                                             AS observed_days,
# MAGIC     min(discount_percent)                                  FILTER (WHERE discount_percent > 0) AS min_discount,
# MAGIC     max(discount_percent)                                                                      AS max_discount,
# MAGIC     max(current_price)                                     FILTER (WHERE discount_percent = 0) AS price_before_sale,
# MAGIC     min(current_price)                                     FILTER (WHERE discount_percent > 0) AS lowest_sale_price,
# MAGIC     max(current_price)                                     FILTER (WHERE discount_percent > 0) AS highest_sale_price,
# MAGIC     max(list_price)                                        FILTER (WHERE discount_percent > 0) AS max_list_during_sale
# MAGIC   FROM islands
# MAGIC   GROUP BY appid, run_key
# MAGIC   HAVING count_if(discount_percent > 0) > 0 --Filter for apps that actually have been on sales
# MAGIC )
# MAGIC SELECT
# MAGIC   r.* EXCEPT (run_key),
# MAGIC   datediff(r.end_day, r.start_day) + 1                                   AS length_days,
# MAGIC   r.start_day = b.first_day                                               AS started_before_series,
# MAGIC   r.end_day = b.last_day                                                  AS still_running,
# MAGIC   -- How much the buyer saves. Package switches that change the non discounted price affect this if not handled
# MAGIC   round(100 * (1 - try_divide(r.lowest_sale_price,  r.price_before_sale)), 1) AS real_discount_best_pct,
# MAGIC   round(100 * (1 - try_divide(r.highest_sale_price, r.price_before_sale)), 1) AS real_discount_worst_pct,
# MAGIC   r.max_list_during_sale != r.price_before_sale                           AS list_price_switched
# MAGIC FROM runs AS r
# MAGIC CROSS JOIN bounds AS b

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Price changes between consecutive priced observations accounting for package switches
# MAGIC CREATE OR REPLACE TABLE steam.gold.insights_price_changes AS
# MAGIC WITH lagged AS (
# MAGIC   SELECT
# MAGIC     appid, app_name, collected_at, list_price, current_price, discount_percent,
# MAGIC     lag(collected_at)     OVER w AS prev_collected_at,
# MAGIC     lag(current_price)    OVER w AS prev_price,
# MAGIC     lag(list_price)       OVER w AS prev_list,
# MAGIC     lag(discount_percent) OVER w AS prev_discount
# MAGIC   FROM steam.silver.prices
# MAGIC   WHERE price_status = 'priced' -- filter for failed fetches and free and unreleased
# MAGIC   WINDOW w AS (PARTITION BY appid ORDER BY collected_at)
# MAGIC )
# MAGIC SELECT
# MAGIC   *,
# MAGIC   round(100 * (current_price - prev_price) / prev_price, 1) AS change_pct,
# MAGIC   CASE
# MAGIC     WHEN list_price != prev_list AND discount_percent = prev_discount AND discount_percent > 0
# MAGIC       THEN 'package_switch'
# MAGIC     WHEN list_price != prev_list AND discount_percent != prev_discount
# MAGIC       THEN 'sale_with_package_switch'
# MAGIC     WHEN list_price != prev_list
# MAGIC       THEN 'list_price_change' -- real change of the regular price
# MAGIC     WHEN discount_percent != prev_discount
# MAGIC       THEN 'sale'
# MAGIC     ELSE 'other'
# MAGIC   END AS change_kind
# MAGIC FROM lagged
# MAGIC WHERE prev_price IS NOT NULL
# MAGIC   AND current_price != prev_price

# COMMAND ----------

# Checks
failures = []

dup_runs = spark.sql("""
    SELECT count(*) AS n FROM (
        SELECT appid, start_day FROM steam.gold.insights_discount_runs
        GROUP BY appid, start_day HAVING count(*) > 1)
""").first()["n"]
if dup_runs:
    failures.append(f"{dup_runs} (appid, start_day) pairs appear more than once in gold")

bad_lengths = spark.sql("""
    SELECT count(*) AS n FROM steam.gold.insights_discount_runs
    WHERE start_day > end_day OR observed_days < 1 OR observed_days > length_days
""").first()["n"]
if bad_lengths:
    failures.append(f"{bad_lengths} error in discount runs")

bad_runs = spark.sql("""
    SELECT count(*) AS n FROM steam.gold.insights_collection_runs
    WHERE attempted_apps = 0 OR success_apps > attempted_apps
""").first()["n"]
if bad_runs:
    failures.append(f"{bad_runs} collection bad runs")

if failures:
    raise AssertionError("; ".join(failures))

other_changes = spark.sql(
    "SELECT count(*) AS n FROM steam.gold.insights_price_changes WHERE change_kind = 'other'"
).first()["n"]
print(f"checks passed with {other_changes} other changes")