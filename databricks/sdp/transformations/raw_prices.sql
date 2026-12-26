-- Like steam.bronze.raw_prices

CREATE OR REFRESH STREAMING TABLE raw_prices
AS SELECT
  appid,
  collected_at,
  response_json,
  _metadata.file_path AS source_file,
  to_date(regexp_extract(_metadata.file_path, 'dt=(\\d{4}-\\d{2}-\\d{2})', 1)) AS obs_date,
  current_timestamp() AS _ingested_at
FROM STREAM read_files(
  '/Volumes/steam/bronze/s3_raw/steam_api/dt=*/prices_*.jsonl',
  format => 'json',
  schema => 'appid BIGINT, collected_at STRING, response_json STRING'
);