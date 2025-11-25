WITH indicator_base AS (
    SELECT
        symbol,
        price_date,
        close,
        volume,
        -- Example indicator calculations (customize these as needed)
        AVG(close) OVER (
            PARTITION BY symbol
            ORDER BY price_date
            ROWS BETWEEN 19 PRECEDING AND CURRENT ROW
        ) AS sma_20,

        AVG(close) OVER (
            PARTITION BY symbol
            ORDER BY price_date
            ROWS BETWEEN 49 PRECEDING AND CURRENT ROW
        ) AS sma_50,

        -- Dummy logic for the rest, customize as needed!
        100 * (close - LAG(close, 14) OVER (PARTITION BY symbol ORDER BY price_date)) / NULLIF(LAG(close, 14) OVER (PARTITION BY symbol ORDER BY price_date), 0) AS rsi_14,
        close - LAG(close, 10) OVER (PARTITION BY symbol ORDER BY price_date) AS momentum_10,
        (close / NULLIF(LAG(close, 1) OVER (PARTITION BY symbol ORDER BY price_date), 0)) - 1 AS daily_return,
        CASE
            WHEN AVG(close) OVER (
                PARTITION BY symbol
                ORDER BY price_date
                ROWS BETWEEN 19 PRECEDING AND CURRENT ROW
            ) >
            AVG(close) OVER (
                PARTITION BY symbol
                ORDER BY price_date
                ROWS BETWEEN 49 PRECEDING AND CURRENT ROW
            )
            THEN 'UP'
            ELSE 'DOWN'
        END AS trend_flag
    FROM
        {{ ref('stg_raw_prices') }}
)
SELECT
    symbol,
    price_date,
    sma_20,
    sma_50,
    rsi_14,
    momentum_10,
    daily_return,
    trend_flag
FROM (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY symbol, price_date
            ORDER BY sma_20 DESC  -- choose any "tie-breaker" here
        ) AS row_num
    FROM indicator_base
)
WHERE row_num = 1
