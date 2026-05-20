import json
from pyspark.sql.functions import col, concat, coalesce, when, current_timestamp, udf, lit, broadcast
from pyspark.sql.types import StructType
from config.configuration import CONF
from src.utils.dq_udfs import udfDatePattern
from pyspark.sql import Row

class DQRules:
    def __init__(self, rule_list_schema, rule_assign_schema):
        self.rule_list_schema = rule_list_schema
        self.rule_assign_schema = rule_assign_schema
        self.spark = CONF.spark

    def read_json_to_df(self, json_path, schema):
        with open(json_path, 'r') as f:
            data = json.load(f)
        
        # If the top-level structure is a list of records
        if isinstance(data, list):
            rows = [Row(**record) for record in data]
        else:
            rows = [Row(**data)]

        return self.spark.createDataFrame(rows, schema=schema)
    
    def read_csv_to_df(self,csv_path,schema):
        DataFrame = self.spark.read.format("csv") \
                        .option("header",'true') \
                        .option("delimiter",',') \
                        .option("multiLine","true") \
                        .option("escape","\'") \
                        .schema(schema) \
                        .load(csv_path)
        return DataFrame

    def load_final_dq_table(self, rule_list_csv_path: str, rule_assign_csv_path: str, rule_table: str):
        # Load data from CSV files
        rule_list_df = self.read_csv_to_df(rule_list_csv_path, self.rule_list_schema)
        rule_assign_df = self.read_csv_to_df(rule_assign_csv_path, self.rule_assign_schema)

        # Broadcast rule list
        rule_list_df_broadcast = broadcast(rule_list_df).alias("rl")
        rule_assign_df = rule_assign_df.alias("ra")

        # Join and transform
        rule_table_df = rule_assign_df.join(rule_list_df_broadcast, on="rule_name", how="inner") \
            .select(
                concat(col("catalog_name"), lit('.'), col("schema_name"), lit('.'), col("object_name")).alias("object_id"),
                col("catalog_name"),
                col("schema_name"),
                col("object_name"),
                col("column_name"),
                col("rule_name"),
                coalesce(col("rule_assigned_logic"), col("rule_override_common_logic"), col("rule_sample_logic")).alias("rule_logic"),
                col("category").alias("rule_catg"),
                col("src_filter"),
                col("threshold").cast("double").alias("dq_threshold"),
                col("weightage").cast("double").alias("dq_weightage"),
                when(col("rl.active_flag") == False, False).otherwise(col("ra.active_flag")).alias("active_flag"),
                lit("dquest_user").alias("created_by"),
                lit("dquest_user").alias("updated_by"),
                current_timestamp().alias("aud_insert_date"),
                current_timestamp().alias("aud_update_date")
            )
        # Apply date pattern UDF if needed
        dq_rule_df = rule_table_df.withColumn(
            "rule_logic",
            when(
                col("rule_name") == "DATE", udfDatePattern(col("rule_logic"))
            ).otherwise(col("rule_logic"))
        )
        # Save the final rule table
        dq_rule_df.write.mode("overwrite").format("delta").saveAsTable(rule_table)

