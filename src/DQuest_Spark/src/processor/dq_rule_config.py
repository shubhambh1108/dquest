from pyspark.sql.functions import (
    col, concat, coalesce, when, current_timestamp, lit, broadcast
)
from dquest_pkg.config.configuration import CONF
from dquest_pkg.utils.dq_udfs import udfDatePattern


class DQRules:
    def __init__(self):
        self.spark = CONF.spark

    def read_table_to_df(self, table_name):
        """
        Reads a managed/external table from catalog and returns as DataFrame.
        """
        return self.spark.table(table_name)

    def load_final_dq_table(self, rule_list_table: str, rule_assign_table: str, rule_table: str):
        """
        Reads rule list and rule assignment tables,
        joins them to create final DQ rule table (including source_system),
        and writes as Delta table.

        Ensures:
        - source_system is populated from rule_assign_table
        - source_system is placed right after object_id in final schema
        """
        print(f"Reading rule list from: {rule_list_table}")
        print(f"Reading rule assignment from: {rule_assign_table}")

        # Read from Delta tables
        rule_list_df = self.read_table_to_df(rule_list_table)
        rule_assign_df = self.read_table_to_df(rule_assign_table)

        # Broadcast smaller rule_list table for join performance
        rule_list_df_broadcast = broadcast(rule_list_df).alias("rl")
        rule_assign_df = rule_assign_df.alias("ra")

        # Join and transform – including source_system
        rule_table_df = (
            rule_assign_df.join(rule_list_df_broadcast, on="rule_name", how="inner")
            .select(
                # --- Primary Key ---
                concat(
                    col("ra.catalog_name"), lit('.'), 
                    col("ra.schema_name"), lit('.'), 
                    col("ra.object_name")
                ).alias("object_id"),

                # --- NEW: source_system (right after object_id) ---
                coalesce(col("ra.source_system"), lit("UNKNOWN")).alias("source_system"),

                # --- Object Hierarchy ---
                col("ra.catalog_name"),
                col("ra.schema_name"),
                col("ra.object_name"),
                col("ra.column_name"),

                # --- Rule Details ---
                col("rl.rule_name"),
                coalesce(
                    col("ra.rule_logic"),
                    col("rl.rule_override_common_logic"),
                    col("rl.rule_sample_logic")
                ).alias("rule_logic"),
                col("rl.category").alias("rule_catg"),
                col("ra.src_filter"),

                # --- Threshold & Weightage ---
                col("ra.dq_threshold").cast("double").alias("dq_threshold"),
                col("ra.dq_weightage").cast("double").alias("dq_weightage"),

                # --- Active Flag Logic ---
                when(col("rl.active_flag") == False, False)
                .otherwise(col("ra.active_flag"))
                .alias("active_flag"),

                # --- Audit Columns ---
                lit("dquest_user").alias("created_by"),
                lit("dquest_user").alias("updated_by"),
                current_timestamp().alias("aud_insert_date"),
                current_timestamp().alias("aud_update_date")
            )
        )

        # Apply DATE pattern UDF only when rule_name is "DATE"
        dq_rule_df = rule_table_df.withColumn(
            "rule_logic",
            when(
                col("rule_name") == "DATE",
                udfDatePattern(col("rule_logic"))
            ).otherwise(col("rule_logic"))
        )

        # Write to final Delta table (overwrite mode)
        print(f"Writing final DQ Rule table to: {rule_table}")
        (
            dq_rule_df
            .write
            .mode("overwrite")
            .format("delta")
            .saveAsTable(rule_table)
        )
        print("✅ DQ Rule table populated successfully.")