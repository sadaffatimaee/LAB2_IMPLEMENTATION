from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from datetime import datetime
import traceback
from airflow.datasets import Dataset

SNOWFLAKE_CONN_ID = "snowflake_conn"
SF_DB  = Variable.get("sf_database",  default_var="USER_DB_JELLYFISH")
SF_SC  = Variable.get("sf_schema",    default_var="RAW")
SF_WH  = Variable.get("sf_warehouse", default_var="JELLYFISH_QUERY_WH")

RAW_PRICES_DS = Dataset(f"snowflake://{SF_DB}/{SF_SC}/RAW_PRICES")

with DAG(
    dag_id="TrainPredict",
    description="Snowflake ML: model training + forecast + final merge with full idempotency & SQL try/catch.",
    schedule=[RAW_PRICES_DS],
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["snowflake","ml","elt"],
) as dag:

    @task
    def train_and_predict():

        hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)
        conn = hook.get_conn()
        cur = conn.cursor()

        try:
            # Switch to correct context
            cur.execute(f"USE WAREHOUSE {SF_WH}")
            cur.execute(f"USE DATABASE {SF_DB}")
            cur.execute(f"USE SCHEMA {SF_SC}")

            # ================================================================
            # 1. TRAIN MODEL (with SQL Transaction + Try/Catch)
            # ================================================================
            try:
                cur.execute("BEGIN")

                cur.execute("""
                    CREATE OR REPLACE VIEW TRAIN_VIEW AS
                    SELECT TRADE_DATE AS DATE, CLOSE, SYMBOL
                    FROM RAW_PRICES
                """)

                cur.execute("""
                    CREATE OR REPLACE SNOWFLAKE.ML.FORECAST PREDICT_STOCK_PRICE (
                        INPUT_DATA        => SYSTEM$REFERENCE('VIEW','TRAIN_VIEW'),
                        SERIES_COLNAME    => 'SYMBOL',
                        TIMESTAMP_COLNAME => 'DATE',
                        TARGET_COLNAME    => 'CLOSE',
                        CONFIG_OBJECT     => {'ON_ERROR':'SKIP'}
                    )
                """)

                cur.execute("COMMIT")
                print("MODEL TRAINING COMMITTED.")

            except Exception as e:
                cur.execute("ROLLBACK")
                print("ERROR DURING TRAIN — ROLLBACK EXECUTED.")
                traceback.print_exc()
                raise

            # ================================================================
            # 2. FORECAST STEP  (with SQL Transaction + Try/Catch)
            # ================================================================
            try:
                cur.execute("BEGIN")

                cur.execute("""
                    CALL PREDICT_STOCK_PRICE!FORECAST(
                        FORECASTING_PERIODS => 7,
                        CONFIG_OBJECT => {'prediction_interval': 0.90}
                    )
                """)

                qid = cur.sfqid  # store query ID for RESULT_SCAN

                cur.execute(f"""
                    CREATE OR REPLACE TABLE FORECAST_7D AS
                    SELECT 
                        REPLACE(series,'"','') AS SYMBOL,
                        ts::DATE               AS FORECAST_DATE,
                        forecast               AS YHAT,
                        lower_bound            AS YHAT_LOWER,
                        upper_bound            AS YHAT_UPPER,
                        CURRENT_TIMESTAMP()    AS CREATED_AT
                    FROM TABLE(RESULT_SCAN('{qid}'))
                """)

                cur.execute("COMMIT")
                print("FORECAST TABLE COMMITTED.")

            except Exception as e:
                cur.execute("ROLLBACK")
                print("ERROR DURING FORECAST — ROLLBACK EXECUTED.")
                traceback.print_exc()
                raise

            # ================================================================
            # 3. BUILD FINAL_PRICES — FULL IDEMPOTENT MERGE + SQL SAFETY
            # ================================================================
            try:
                cur.execute("BEGIN")

                # Create table if not exists (idempotent)
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS FINAL_PRICES (
                        SYMBOL STRING,
                        PRICE_DATE DATE,
                        PRICE FLOAT,
                        SOURCE STRING,
                        CREATED_AT TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
                        CONSTRAINT PK_FP PRIMARY KEY (SYMBOL, PRICE_DATE, SOURCE)
                    );
                """)

                # Merge ACTUAL rows idempotently
                cur.execute("""
                    MERGE INTO FINAL_PRICES tgt
                    USING (
                        SELECT 
                            SYMBOL,
                            TRADE_DATE AS PRICE_DATE,
                            CLOSE AS PRICE,
                            'ACTUAL' AS SOURCE
                        FROM RAW_PRICES
                    ) src
                    ON tgt.SYMBOL = src.SYMBOL 
                    AND tgt.PRICE_DATE = src.PRICE_DATE
                    AND tgt.SOURCE = 'ACTUAL'
                    WHEN MATCHED THEN UPDATE SET
                        PRICE = src.PRICE,
                        CREATED_AT = CURRENT_TIMESTAMP()
                    WHEN NOT MATCHED THEN INSERT (
                        SYMBOL, PRICE_DATE, PRICE, SOURCE
                    ) VALUES (
                        src.SYMBOL, src.PRICE_DATE, src.PRICE, src.SOURCE
                    );
                """)

                # Merge FORECAST rows idempotently
                cur.execute(f"""
                    MERGE INTO FINAL_PRICES tgt
                    USING (
                        SELECT 
                            REPLACE(series,'"','') AS SYMBOL,
                            ts::DATE AS PRICE_DATE,
                            forecast AS PRICE,
                            'FORECAST' AS SOURCE
                        FROM TABLE(RESULT_SCAN('{qid}'))
                    ) src
                    ON tgt.SYMBOL = src.SYMBOL 
                    AND tgt.PRICE_DATE = src.PRICE_DATE
                    AND tgt.SOURCE = 'FORECAST'
                    WHEN MATCHED THEN UPDATE SET
                        PRICE = src.PRICE,
                        CREATED_AT = CURRENT_TIMESTAMP()
                    WHEN NOT MATCHED THEN INSERT (
                        SYMBOL, PRICE_DATE, PRICE, SOURCE
                    ) VALUES (
                        src.SYMBOL, src.PRICE_DATE, src.PRICE, src.SOURCE
                    );
                """)

                cur.execute("COMMIT")
                print("FINAL_PRICES MERGE COMMITTED.")

            except Exception as e:
                cur.execute("ROLLBACK")
                print("ERROR DURING FINAL_PRICES MERGE — ROLLBACK EXECUTED.")
                traceback.print_exc()
                raise

        except Exception:
            print("TOP-LEVEL TASK FAILURE.")
            traceback.print_exc()
            raise

        finally:
            cur.close()
            conn.close()

    train_and_predict()
