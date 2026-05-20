from datetime import datetime
import json
from pyspark.sql.functions import col, max as spark_max, coalesce, lit
from pyspark.sql import Row
from config.configuration import CONF

def get_last_checkpoint(table_id: str) -> str:
    """
    Fetch the latest checkpoint timestamp for a given table_id.
    Returns ISO timestamp string or a default value.
    """
    try:
        dq_table = f"{CONF.dq_catalog}.{CONF.dq_schema}.dq_job_execution_detail"

        df = CONF.spark.table(dq_table)

        # Filter for latest successful checkpoint for given table and column
        filtered_df = (
            df.filter(
                (col("table_id") == table_id) &
                (col("status") == "SUCCESS")
            )
            .orderBy(col("__created_at").desc())
            .limit(1)
        )

        result = filtered_df.collect()

        if result:
            checkpoint_ts = result[0]["checkpoint_value"]
            return checkpoint_ts.isoformat() if checkpoint_ts else "1970-01-01T00:00:00"
        else:
            return "1970-01-01T00:00:00"

    except Exception as e:
        print(f"Error retrieving checkpoint for {table_id}: {e}")
        return "1970-01-01T00:00:00"
    


def write_checkpoint(
    job_id: str,
    table_id: str,
    checkpoint_col_name: str,
    checkpoint_col_dtype: str,
    status: str,
    records_processed: int
):
    """
    Insert a new row into dq_job_execution_detail after data processing.
    checkpoint_value is a JSON string like: {"__created_at": "...", "__updated_at": "..."}
    """
    try:
        dq_table = f"{CONF.dq_catalog}.{CONF.dq_schema}.dq_job_execution_detail"
        
        # Load the source data table as a DataFrame
        src_df = CONF.spark.table(table_id)

        # Initialize max_ts with default (in case both columns are missing)
        max_ts = datetime(1900, 1, 1)

        # Check if timestamp columns exist
        src_cols = src_df.columns
        timestamp_cols = []

        if "__created_at" in src_cols:
            timestamp_cols.append(spark_max(col("__created_at")).alias("max_created_at"))
        else:
            timestamp_cols.append(lit(None).cast("timestamp").alias("max_created_at"))

        if "__updated_at" in src_cols:
            timestamp_cols.append(spark_max(col("__updated_at")).alias("max_updated_at"))
        else:
            timestamp_cols.append(lit(None).cast("timestamp").alias("max_updated_at"))

        max_ts_row = src_df.agg(*timestamp_cols).collect()[0]

        # Get the latest timestamp value
        if max_ts_row["max_created_at"] or max_ts_row["max_updated_at"]:
            max_ts = max(
                max_ts_row["max_created_at"] or datetime(1900, 1, 1),
                max_ts_row["max_updated_at"] or datetime(1900, 1, 1)
            )
        row = Row(
            job_id=job_id,
            table_id=table_id,
            checkpoint_col_name=checkpoint_col_name,
            checkpoint_col_dtype=checkpoint_col_dtype,
            checkpoint_value=max_ts,
            status=status,
            records_processed=records_processed,
            __created_at=datetime.utcnow(),
            __updated_at=datetime.utcnow()
        )

        spark_df = CONF.spark.createDataFrame([row])
        spark_df.write.format("delta").mode("append").saveAsTable(dq_table)
        print(f"Checkpoint written for table {table_id}")

    except Exception as e:
        print(f"Error writing checkpoint for {table_id}: {e}")
