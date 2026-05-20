import argparse
import json
import os
import random
import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import Row
import dquest_pkg.config
from dquest_pkg.scripts.create_metadata_tables import create_metadata_tables
from dquest_pkg.scripts.populate_rule_table import populate_rule_table
from dquest_pkg.scripts.run_rule_engine_pipeline import run_rule_engine
from dquest_pkg.config.configuration import CONF
import importlib.resources

  
def retry_with_backoff(func,*args,max_retries=5,retry_delay=10,concurrency_errors=("ConcurrentAppendException", "concurrent       update", "overwrite")):
    """
    Generic retry wrapper with jitter backoff for concurrency-related failures.
    func: function to call
    args, kwargs: parameters passed to func
    """
    random_min = 0.5
    random_max = 15

    for attempt in range(1, max_retries + 1):
        try:
            return func(*args)   # call the function
        except Exception as e:
            error_msg = str(e)
            is_concurrency_error = any(err.lower() in error_msg.lower() for err in concurrency_errors)

            if attempt < max_retries and is_concurrency_error:
                jitter = random.uniform(random_min, random_max) * retry_delay
                print(f"[Retry {attempt}/{max_retries}] Concurrency issue detected: '{error_msg}'. "
                    f"Retrying in {round(jitter,2)} seconds...")
                
                time.sleep(jitter)
                random_min = random_max
                random_max += 20  
                continue
            
            # Last attempt 
            print(f"FAILED, failed after {attempt} attempts: {error_msg}")
            break
            


def update_config_json(json_path: str, catalog_name: str) -> None:
    """
    Update the dq_catalog field in config.json.
    """
    try:
        with open(json_path, "r") as f:
            data = json.load(f)

        if isinstance(data, list):
            for row in data:
                if isinstance(row, dict):
                    row["dq_catalog"] = catalog_name
        elif isinstance(data, dict):
            data["dq_catalog"] = catalog_name
            print(f"Updated config data: {data} , json_path : {json_path}")
        else:
            raise ValueError(f"Unexpected JSON structure: {type(data)}")

        with open(json_path, "w") as f:
            json.dump(data, f, indent=2)

        print(f"Updated config.json with dq_catalog='{catalog_name}'")

    except Exception as e:
        print(f"Error updating config.json: {str(e)}")


def get_object_ids(catalog_name: str, schema_name: str, object_names: list) -> list:
    """
    Generate fully qualified object IDs from catalog, schema, and list of object names.
    """
    return [f"{catalog_name}.{schema_name}.{obj}" for obj in object_names]


def run_rule_engine_for_objects(catalog_name: str, object_ids: list, source_system: str):
    """
    Run rule engine only for the specified object_ids.
    """
    spark = SparkSession.getActiveSession()
    if not spark:
        spark = SparkSession.builder.appName("DQValidation").getOrCreate()

    dq_schema = CONF.dq_schema
    dq_rule_table = f"{catalog_name}.{dq_schema}.dq_rule_table"

    print(f"Running rule engine for {len(object_ids)} object(s): {object_ids}")
    print(f"Source System: {source_system}")

    # Get active rules for the specified object_ids
    in_clause = "', '".join(object_ids)
    query = f"""
        SELECT DISTINCT object_id 
        FROM {dq_rule_table} 
        WHERE active_flag = true 
          AND object_id IN ('{in_clause}')
    """
    print(f"Executing query: {query}")

    def get_active_objects():
        return spark.sql(query).collect()
    
    active_objects = retry_with_backoff(get_active_objects)

    for row in active_objects:
        obj_id = row['object_id']
        print(f"Running rule engine for: {obj_id}")
        run_rule_engine(catalog_name, obj_id, source_system)


def tag_columns_with_dq_results(catalog_name: str, object_ids: list):
    """
    Apply DQ tags (dq_passed, dq_failed, Not_applicable) to columns of specified tables.
    """
    spark = SparkSession.getActiveSession()
    dq_schema = CONF.dq_schema
    dq_bad_summary = f"{catalog_name}.{dq_schema}.dq_bad_summary_by_rule"

    print(f"Tagging columns for {len(object_ids)} table(s)...")

    for target_table in object_ids:
        print(f"Processing table: {target_table}")

        # Get all columns
        try:
            all_cols = [field.name for field in spark.table(target_table).schema.fields]
        except Exception as e:
            print(f"Could not read schema for {target_table}: {e}")
            continue

        all_cols_df = spark.createDataFrame([Row(column_name=col) for col in all_cols])

        # Get DQ results
        dq_tagged = spark.sql(f"""
            SELECT
                column_name,
                CASE 
                    WHEN MAX(CAST(threshold_fail_flag AS BOOLEAN)) = TRUE THEN 'dq_failed'
                    WHEN MAX(CAST(threshold_fail_flag AS BOOLEAN)) = FALSE THEN 'dq_passed'
                    ELSE 'Not_applicable'
                END AS TAG
            FROM {dq_bad_summary}
            WHERE object_id = '{target_table}'
            GROUP BY column_name
        """)

        # Join and fill missing tags
        final_tags = (
            all_cols_df.alias("a")
            .join(dq_tagged.alias("b"), on="column_name", how="left")
            .withColumn("TAG", F.coalesce(F.col("b.TAG"), F.lit("Not_applicable")))
            .select("column_name", "TAG")
        )

        # Apply tags
        for row in final_tags.collect():
            col = row["column_name"]
            tag_val = row["TAG"]
            try:
                spark.sql(f"""
                    ALTER TABLE {target_table}
                    ALTER COLUMN {col}
                    SET TAGS ('DQ_TAG' = '{tag_val}')
                """)
                print(f"  Tagged `{col}` → {tag_val}")
            except Exception as e:
                print(f"  Failed to tag `{col}`: {e}")

        print(f"Tags applied for table: {target_table}")


def apply_health_score_tags(catalog_name: str, object_ids: list):
    """
    Apply Health Score tag to tables.
    """
    spark = SparkSession.getActiveSession()
    dq_schema = CONF.dq_schema
    dq_summary_table = f"{catalog_name}.{dq_schema}.dq_object_health_summary"

    print("Applying health score tags...")

    try:
        health_scores = spark.sql(f"""
            SELECT object_id, ROUND(AVG(health_score)) AS health_score
            FROM {dq_summary_table}
            WHERE object_id IN ({', '.join([f"'{oid}'" for oid in object_ids])})
            GROUP BY object_id
        """).collect()

        health_dict = {row["object_id"]: int(row["health_score"]) for row in health_scores}

        for table in object_ids:
            score = health_dict.get(table)
            if score is not None:
                if score < 70:
                    score_with_pct = "below 70%"
                else:
                    score_with_pct = f"{score}%"
                spark.sql(f"""
                    ALTER TABLE {table}
                    SET TAGS ('Health Score' = '{score_with_pct}')
                """)
                print(f"Applied Health Score {score_with_pct} for {table}")
            else:
                print(f"No health score for {table}")
    except Exception as e:
        print(f"Error applying health scores: {e}")


def main(catalog_name: str, schema_name: str, object_names: list, source_system: str):
    """
    Main DQ validation pipeline for multiple tables.
    """
    spark = SparkSession.builder.appName("DQValidation").getOrCreate()

    # Generate object IDs
    object_ids = get_object_ids(catalog_name, schema_name, object_names)
    print(f"Processing {len(object_ids)} table(s): {object_ids}")
    print(f"Source System: {source_system}")

    # Update config.json
    current_dir = os.path.dirname(os.path.abspath(__file__))
    json_path = os.path.join(current_dir, "../config/config.json")
    retry_with_backoff(create_metadata_tables, catalog_name)
    

    # Set DQ path
    dq_path = os.path.dirname(current_dir)
    os.environ['_dqPath'] = dq_path
    print(f"DQ Path set: {dq_path}")

    # === Step 1: Create Metadata Tables (once per catalog) ===
    print("Creating metadata tables...")
    retry_with_backoff(create_metadata_tables, catalog_name)
    

    # === Step 2: Populate Rule Table (once per run) ===
    print("Populating rule table...")
    retry_with_backoff(populate_rule_table, catalog_name, "dq_rule_list", "dq_rule_assignment")
  

    # === Step 3: Run Rule Engine on Specified Tables Only ===
    retry_with_backoff(run_rule_engine_for_objects, catalog_name, object_ids, source_system)
    

    # === Step 4: Tag Columns ===
    retry_with_backoff(tag_columns_with_dq_results, catalog_name, object_ids)
  

    # === Step 5: Apply Health Scores ===
    retry_with_backoff(apply_health_score_tags, catalog_name, object_ids)
    

    print("DQ Validation Pipeline Completed!")


# ==================== CLI Entry Point ====================
if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="DQ Rule Validation for Multiple Tables")
    parser.add_argument("--catalog_name", required=True, help="Catalog name (e.g., padella_dev)")
    parser.add_argument("--schema_name", required=True, help="Schema name (e.g., workday_gold)")
    parser.add_argument(
        "--object_name",
        nargs="+",
        required=True,
        help="One or more table names (e.g., dim_cost_center dim_employee)"
    )
    parser.add_argument(
        "--source_system",
        required=True,
        help="Source system name (e.g., workday, sap, oracle)"
    )
    args = parser.parse_args()

    main(args.catalog_name, args.schema_name, args.object_name, args.source_system)