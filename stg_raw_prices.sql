SELECT
  symbol,
  trade_date AS price_date,
  close,
  volume
FROM (
  SELECT
    *,
    ROW_NUMBER() OVER (
      PARTITION BY symbol, trade_date
      ORDER BY close DESC
    ) AS row_num
  FROM {{ source('RAW', 'RAW_PRICES') }}
)
WHERE row_num = 1
