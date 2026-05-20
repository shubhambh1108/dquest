# dquest_pkg/scripts/dq_reconcile_logger.py
# Dedicated module for safe, retry-aware operations on dq_reconcile_summery table
# Author: Your Name
# Added: 2025-11-24

import random
import time
import json
from datetime import datetime
from pyspark.sql import SparkSession

from pyspark.sql import Row
from pyspark.sql.types import (
    StructType, StructField, IntegerType, StringType, LongType
)


class DQReconcileLogger:
    """
    Safe, retry-aware logger for the dq_reconcile_summery Delta table.
    Handles ConcurrentAppendException automatically with smart backoff.
    """

    @staticmethod
    def delta_retry_operation(
        operation_func,
        max_retries: int = 7,
        min_delay_mins: int = 1,
        base_delay:int =2,
        max_delay_mins: int = 12
    ):
        """Robust retry with random delay on Delta concurrency conflicts"""
        last_exception = None
        for attempt in range(max_retries):
            try:
                return operation_func()
            except Exception as e:
                last_exception = e
                error_msg = str(e).lower()
                is_concurrency = any(
                    phrase in error_msg for phrase in [
                        "concurrentappendexception",
                        "concurrent update",
                        "concurrent write",
                        "operation aborted"
                    ]
                )
                if is_concurrency and attempt < max_retries - 1:
                    wait_mins = random.randint(min_delay_mins, max_delay_mins)
                    print(f"Delta conflict detected → retrying in {wait_mins} minute(s) "
                          f"(attempt {attempt + 1}/{max_retries})")
                    time.sleep(wait_mins * 60)
                else:
                    raise last_exception
        raise last_exception
    
    @staticmethod
    def create_dq_reconcile_summery(spark,catalog_name_param):
   
        # Create dq_reconcile_summery table  if they don't exist
        table_name = f"{catalog_name_param}.dq_metadata.dq_reconcile_summery"
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {table_name} (
                api_id INTEGER,
                env STRING,
                parent_name STRING,
                service_name STRING,
                bronze_layer_count LONG,
                silver_layer_count LONG,
                is_bs_reconciled STRING, 
                gold_layer_count STRING,
                is_incremental STRING, 
                from_date STRING, 
                to_date STRING,
                run_id STRING, 
                run_timestamp STRING,
                source_system STRING
            
            ) USING DELTA PARTITIONED BY (env)
        """)

        spark.sql(f"REFRESH TABLE {catalog_name_param}.dq_metadata.dq_reconcile_summery")
        display({'message': 'dq_reconcile_summery table created or verified'})

    @staticmethod
    def write_dq_log(
        spark,
        api_id, env, catalog_name, parent_name, service_name,
        bronze_layer_count=None, silver_layer_count=None,
        is_bs_reconciled=None, gold_layer_count=None,
        is_incremental=None, from_date=None, to_date=None,
        run_id=None, source_system=None          # ← This was missing in Row!
    ):
        """Append new reconciliation row with retry"""
        def _perform_write():
            api_id_int = int(float(api_id))

            schema = StructType([
                StructField("api_id", IntegerType(), True),
                StructField("env", StringType(), True),
                StructField("parent_name", StringType(), True),
                StructField("service_name", StringType(), True),
                StructField("bronze_layer_count", LongType(), True),
                StructField("silver_layer_count", LongType(), True),
                StructField("is_bs_reconciled", StringType(), True),
                StructField("gold_layer_count", StringType(), True),
                StructField("is_incremental", StringType(), True),
                StructField("from_date", StringType(), True),
                StructField("to_date", StringType(), True),
                StructField("run_id", StringType(), True),
                StructField("run_timestamp", StringType(), False),
                StructField("source_system", StringType(), True),   # ← Column exists
            ])

            row = Row(
                api_id=api_id_int,
                env=env,
                parent_name=parent_name,
                service_name=service_name,
                bronze_layer_count=bronze_layer_count,
                silver_layer_count=silver_layer_count,
                is_bs_reconciled=is_bs_reconciled,
                gold_layer_count=gold_layer_count,
                is_incremental=is_incremental,
                from_date=from_date,
                to_date=to_date,
                run_id=run_id,
                run_timestamp=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                source_system=source_system                     # ← NOW INCLUDED!
            )

            df = spark.createDataFrame([row], schema).coalesce(1)
            table = f"{catalog_name}.dq_metadata.dq_reconcile_summery"
            df.write.mode("append") \
                .option("mergeSchema", "true") \
                .saveAsTable(table)
            spark.sql(f"REFRESH TABLE {table}")
            print(f"Logged reconciliation entry for run_id={run_id}, source_system={source_system}")

        DQReconcileLogger.delta_retry_operation(_perform_write, max_retries=6)

    @staticmethod
    def update_dq_log(spark, catalog_name: str, run_id: str, count_info: dict):
        """Update silver/bronze/gold count + reconciliation flag with retry"""
        def _perform_update():
            table = f"{catalog_name}.dq_metadata.dq_reconcile_summery"
            key = list(count_info.keys())[0]
            raw = count_info[key]

            # Format value safely for SQL
            if key == "gold" and isinstance(raw, (dict, list)):
                value = json.dumps(raw).replace("'", "''")
            else:
                value = str(raw) if raw is not None else "NULL"
                if value != "NULL":
                    value = value.replace("'", "''")

            sql_value = f"'{value}'" if value != "NULL" else "NULL"

            set_clauses = [
                f"target.{key}_layer_count = {sql_value}",
                "target.run_timestamp = current_timestamp()"
            ]

            if key == "silver":
                set_clauses.insert(1, f"""
                    target.is_bs_reconciled = CASE
                        WHEN target.bronze_layer_count = {sql_value} THEN 'Y'
                        ELSE 'N'
                    END
                """)

            set_clause = ",\n    ".join(set_clauses)

            merge_sql = f"""
                MERGE INTO {table} AS target
                USING (SELECT '{run_id}' AS run_id, {sql_value} AS {key}_layer_count) AS source
                ON target.run_id = source.run_id
                WHEN MATCHED THEN
                  UPDATE SET {set_clause}
            """
            spark.sql(merge_sql)
            print(f"Updated dq_reconcile_summery | {key.upper()} | run_id = {run_id}")

        DQReconcileLogger.delta_retry_operation(_perform_update, max_retries=8)