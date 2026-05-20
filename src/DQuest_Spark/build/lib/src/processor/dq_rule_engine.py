from pyspark.sql import functions as F
from pyspark.sql import Window
from collections import defaultdict
from src.storage.delta_storage import DeltaStorage
from config.configuration import CONF
from src.utils.dq_functions import *
from src.utils.send_email import EmailAlert
from src.utils.checkpoint_functions import write_checkpoint
from datetime import datetime

class RuleEngine():
    def __init__(self, dq_catalog, dq_db, dq_rule_table, object_name, src_temp_view):
        self.dq_catalog = dq_catalog
        self.dq_db = dq_db
        self.dq_rule_table = dq_rule_table
        self.object_name = object_name
        self.src_temp_view = src_temp_view

        self.spark = CONF.spark
        self.run_date = CONF.dq_run_date
        self.run_time = CONF.dq_run_time
        self.delta_storage = DeltaStorage()
  
    def execute(self):
        try:
            rule_df = self.get_configured_rules()
            rule_collect = rule_df.toLocalIterator()

            col_rule_map_tmp = [{
                'column_name': col.column_name,
                'rule_type': col.rule_type,
                'rule_logic': col.rule_logic,
                'catalog_name': col.catalog_name,
                'schema_name': col.schema_name,
                'object_name': col.object_name,
            }
            for col in rule_collect]

            # List of columns to drop
            columns_to_drop = {'catalog_name', 'schema_name', 'object_name'}

            # New list of dictionaries with specific columns dropped
            col_rule_map = [
                {key: value for key, value in col.items() if key not in columns_to_drop}
                for col in col_rule_map_tmp
            ]
            src_catalog = col_rule_map_tmp[0]['catalog_name']
            src_schema = col_rule_map_tmp[0]['schema_name']
            src_tbl = col_rule_map_tmp[0]['object_name']

            # function to create temp view from source data
            src_record_cnt_df = self.get_src_record_count(src_catalog, src_schema, src_tbl)
            if src_record_cnt_df.collect()[0].record_cnt > 0:
                final_query = self.process_rules_and_get_final_query(src_catalog, src_schema, src_tbl, self.src_temp_view, col_rule_map)
            
                # bad_df = self.execute_final_sql(final_query)
                bad_df = self.spark.sql(final_query)
                # bad_df.show()

                if bad_df.count() > 0:
                    # load dq_bad_summary_by_rule and dq_final_bad table from bad df
                    self.load_bad_final_data(bad_df)
                write_checkpoint(
                    job_id="dquest_job",
                    table_id=f"{src_catalog}.{src_schema}.{src_tbl}",
                    checkpoint_col_name="__updated_at",
                    checkpoint_col_dtype="timestamp",
                    status="SUCCESS",
                    records_processed=src_record_cnt_df.collect()[0].record_cnt
                )
                # Below tables can be loaded irrespective of bad data availability to get dq pct as 100%
                final_bad_summary_df = self.load_bad_summary_data(bad_df, src_record_cnt_df, rule_df)
                self.load_object_summary_table(final_bad_summary_df)
                self.load_summary_by_object_and_category(final_bad_summary_df)

                return 'Success'
        except Exception as e:
            print(f"Rule engine execution failed: {e}")
            write_checkpoint(
            job_id="dquest_job",
            table_id=f"{src_catalog}.{src_schema}.{src_tbl}",
            checkpoint_col_name="__updated_at",
            checkpoint_col_dtype="timestamp",
            status="FAILED",
            records_processed=0
        )
        return 'Failed'
        
        # Also, we can return this bad df/global temp view to calling function

    def get_configured_rules(self):
        return self.spark.sql(
            f"""
                select *, rule_name as rule_type
                from {self.dq_catalog}.{self.dq_db}.{self.dq_rule_table}
                where active_flag = true
                and concat(catalog_name, '.', schema_name, '.',  object_name) = '{self.object_name}'
            """
        )
    
    def process_rules_and_get_final_query(self, src_catalog, src_schema, src_tbl, src_temp_view, col_rule_map):
        global table_rule_lst
        table_rule_lst = []
        q_list = []
        # Loop through rules and their logic and build final query
        
        # Initialize a defaultdict to group by rule_type
        grouped_data = defaultdict(dict)

        # Iterate through the list of dictionaries
        for item in col_rule_map:
            rule_type = item['rule_type']
            column_name = item['column_name']
            rule_logic = item['rule_logic']
            
            # Add the column and its rule_logic to the corresponding rule_type
            grouped_data[rule_type][column_name] = rule_logic

        grouped_data = dict(grouped_data)

        for rule, col_dict in grouped_data.items():
            rule_type = rule
            formatted_col_dict =  col_dict      
            if rule_type == 'PRIMARY_KEY':
                print("in PK check...")
                query = dq_pk_check(src_catalog, src_schema, src_tbl, src_temp_view,  table_rule_lst, formatted_col_dict)
                if query:
                    q_list.append(query)
            
            if rule_type == 'NULL_CHECK':
                print("in NULL_CHECK check...")
                query = dq_null_check(src_catalog, src_schema,src_tbl, src_temp_view, table_rule_lst, formatted_col_dict)
                if query:
                    q_list.append(query)
                
            if rule_type == 'DATE':
                print("in DATE check...")
                query = dq_date_check(src_catalog, src_schema,src_tbl, src_temp_view, table_rule_lst, formatted_col_dict)
                if query:
                    q_list.append(query)
            if rule_type == 'NUMERIC_CHECK':
                print("in NUMERIC_CHECK check...")
                query = dq_numeric_check(src_catalog, src_schema,src_tbl, src_temp_view, table_rule_lst, formatted_col_dict)
                if query:
                    q_list.append(query)
            
            if rule_type == 'RANGE_CHECK':
                query = dq_range_check(src_catalog, src_schema,src_tbl, src_temp_view, table_rule_lst, formatted_col_dict)
                if query:
                    q_list.append(query)
            if rule_type == 'INTEGER_CHECK':
                print("in INTEGER_CHECK check...")
                query = dq_integer_check(src_catalog, src_schema,src_tbl, src_temp_view, table_rule_lst, formatted_col_dict)
                if query:
                    q_list.append(query)
            if rule_type == 'LOV_CHECK':
                print("in LOV_CHECK check...")
                query = dq_lov_check(src_catalog, src_schema,src_tbl, src_temp_view, table_rule_lst, formatted_col_dict)
                if query:
                    q_list.append(query)
            if rule_type == 'ERROR_LOV_CHECK':
                print("in ERROR_LOV_CHECK check...")
                query = dq_err_lov_check(src_catalog, src_schema,src_tbl, src_temp_view, table_rule_lst, formatted_col_dict)
                if query:
                    q_list.append(query)
            if rule_type == 'INVALID_CHARACTER':
                print("in INVALID_CHARACTER check...")
                query = dq_invalid_char_check(src_catalog, src_schema,src_tbl, src_temp_view, table_rule_lst, formatted_col_dict)
                if query:
                    q_list.append(query)
            if rule_type == 'LENGTH':
                print("in LENGTH check...")
                query = dq_length_check(src_catalog, src_schema,src_tbl, src_temp_view, table_rule_lst, formatted_col_dict)
                if query:
                    q_list.append(query)

            if rule_type == 'PERCENTAGE_CHECK':
                print("in PERCENTAGE_CHECK check...")
                query = dq_percentage_check(src_catalog, src_schema,src_tbl, src_temp_view,   table_rule_lst, formatted_col_dict)
                if query:
                    q_list.append(query)
            
            if rule_type == 'FOREIGN_KEY':
                print("in FOREIGN_KEY check...")
                query = dq_foreign_key_check(src_catalog, src_schema, src_tbl, src_temp_view,  row["ref_table"], row["ref_column"], table_rule_lst, formatted_col_dict)
                if query:
                    q_list.append(query)
            
            if rule_type == 'EMAIL_CHECK':
                print("in EMAIL_CHECK check...")
                query = dq_email_check(src_catalog, src_schema, src_tbl, src_temp_view,   table_rule_lst, formatted_col_dict)
                if query:
                    q_list.append(query)
            
            if rule_type == 'PHONE_CHECK':
                print("in PHONE_CHECK check...")
                query = dq_phone_check(src_catalog, src_schema, src_tbl, src_temp_view,   table_rule_lst, formatted_col_dict)
                if query:
                    q_list.append(query)
            
            if rule_type == 'SPECIAL_CHARACTER_CHECK':
                print("in SPECIAL_CHARACTER_CHECK check...")
                query = dq_special_char_check(src_catalog, src_schema, src_tbl, src_temp_view,  table_rule_lst, formatted_col_dict)
                if query:
                    q_list.append(query)
            
            if rule_type == 'DATE_RANGE':
                print("in DATE_RANGE check...")
                query = dq_date_range_check(src_catalog, src_schema, src_tbl, src_temp_view,   table_rule_lst, formatted_col_dict)
                if query:
                    q_list.append(query)

            if rule_type == 'PATTERN_CHECK':
                print("in PATTERN_CHECK check...")
                query = dq_pattern_check(src_catalog, src_schema, src_tbl, src_temp_view,  table_rule_lst, formatted_col_dict)
                if query:
                    q_list.append(query)
            
            if rule_type == 'UNWANTED_SPACE_CHECK':
                print("in UNWANTED_SPACE_CHECK check...")
                query = dq_space_check(src_catalog, src_schema, src_tbl, src_temp_view,   table_rule_lst, formatted_col_dict)
                if query:
                    q_list.append(query)

            if rule_type == 'CUSTOM':
                print("in Custom SQL check...")
                query = dq_custom_check(src_catalog, src_schema,src_tbl, src_temp_view, table_rule_lst, formatted_col_dict)
                if query:
                    q_list.append(query)
            
        print("table_rule_lst==> ", table_rule_lst)
    
        # print("q_list==> ", q_list)

        combined_query = ''
        if q_list:
            combined_query = 'WITH ' + ' ,\n '.join(q_list)
            # print("combined_query==> ", combined_query)
        
        view_union = " "
        for view_list in table_rule_lst:
                viewname = view_list
                view_union = view_union + f"select __key, catalog_name, schema_name, table_name, column_name, value, error_code, error_desc from  {viewname} UNION ALL "
        view_union = view_union.rsplit(' ', 3)[0]
        

        final_view_union = combined_query + "\n" + view_union
        print("final_view_union==> ", final_view_union)
        return final_view_union

    def get_src_record_count(self, src_catalog, src_schema, src_tbl):
        """
        Creates a temporary view for the source table and calculates the record count.

        Args:
            src_catalog (str): The catalog name.
            src_schema (str): The schema name.
            src_tbl (str): The table name.

        Returns:
            dict: A dictionary containing the catalog name, schema name, table name, and record count.
        """

        src_df = self.spark.sql(f"SELECT * FROM {self.src_temp_view}")

        # Calculate source record count
        src_cnt_by_tbl = {
            "catalog_name": src_catalog,
            "schema_name": src_schema,
            "object_name": src_tbl,
            "record_cnt": src_df.count(),
        }

        # Print the record count for debugging
        print("src_cnt_by_tbl ==> ", src_cnt_by_tbl)

        # Convert the dictionary to a Spark DataFrame
        src_record_cnt_df = self.spark.createDataFrame([src_cnt_by_tbl])  # Wrap in a list to create a single-row DataFrame

        # # Return the record count df
        return src_record_cnt_df

    def load_bad_final_data(self, bad_df):
        
        # Create the final DataFrame with the required transformations
        final_bad_df = bad_df.select(
            F.col("__key"),
            F.concat_ws(".", F.col("catalog_name"), F.col("schema_name"), F.col("table_name")).alias("object_id"),
            F.col("catalog_name"),
            F.col("schema_name"),
            F.col("table_name").alias("object_name"),
            F.to_date(F.lit(self.run_date), "yyyy-MM-dd").alias("run_date"),
            F.lit(self.run_time).alias("run_time"),
            F.col("column_name"),
            F.col("value").alias("column_value"),
            F.col("error_code"),
            F.col("error_desc"),
            F.lit("dquest_task").alias("task_name"),
            F.lit("dquest_job").alias("job_name"),
            F.current_timestamp().alias("aud_insert_date"),
            F.current_timestamp().alias("aud_update_date")
        )

        # final_bad_df.show()

        final_bad_table = f"{self.dq_catalog}.{self.dq_db}.dq_final_bad"

        self.delta_storage.write_to_delta(final_bad_df, final_bad_table)

    def load_bad_summary_data(self, bad_df, src_rec_cnt_df, rule_df):
        """
        Loads bad records summary data into the dq_bad_summary_by_rule table.

        Args:
            bad_df (DataFrame): DataFrame containing bad records.
            src_rec_cnt_df (DataFrame): DataFrame containing source record counts.
            rule_df (DataFrame): DataFrame containing rule configurations.
        """
        # Aggregate bad records to calculate error counts
        temp_bad_sumry_df = bad_df.groupBy(
            "catalog_name", "schema_name", "table_name", "column_name", "error_code", "error_desc"
        ).agg(
            F.count("*").alias("error_cnt")
        )

        # temp_bad_sumry_df.show()
        # src_rec_cnt_df.show()

        # Join the aggregated data with rule configurations and source record counts
        final_bad_summary_df = rule_df.alias("rule").join(
            src_rec_cnt_df.alias("src_cnt"),
            (F.col("rule.catalog_name") == F.col("src_cnt.catalog_name")) &
            (F.col("rule.schema_name") == F.col("src_cnt.schema_name")) &
            (F.col("rule.object_name") == F.col("src_cnt.object_name")),
            "inner"
        ).join(
            temp_bad_sumry_df.alias("err_cnt"),
            (F.col("rule.catalog_name") == F.col("err_cnt.catalog_name")) &
            (F.col("rule.schema_name") == F.col("err_cnt.schema_name")) &
            (F.col("rule.object_name") == F.col("err_cnt.table_name")) &
            (F.col("rule.column_name") == F.col("err_cnt.column_name")) &
            (F.col("rule.rule_name") == F.col("err_cnt.error_code")),
            "left"
        ).select(
            F.concat_ws(".", F.col("rule.catalog_name"), F.col("rule.schema_name"), F.col("rule.object_name")).alias("object_id"),
            F.col("rule.catalog_name"),
            F.col("rule.schema_name"),
            F.col("rule.object_name"),
            F.to_date(F.lit(self.run_date), "yyyy-MM-dd").alias("run_date"),
            F.lit(self.run_time).alias("run_time"),
            F.col("rule.column_name"),
            F.col("rule.rule_catg").alias("category"),
            F.col("rule.rule_name"),
            F.col("err_cnt.error_code"),
            F.col("err_cnt.error_desc"),
            F.col("src_cnt.record_cnt").cast("int").alias("record_cnt"),
            F.coalesce(F.col("err_cnt.error_cnt"), F.lit(0)).cast("int").alias("error_record_cnt"),
            ((1 - (F.coalesce(F.col("err_cnt.error_cnt"), F.lit(0)) / F.col("src_cnt.record_cnt"))) * 100).alias("health_score"),
            F.col("rule.dq_threshold").alias("threshold_health_score"),
            F.when(
                (1 - (F.coalesce(F.col("err_cnt.error_cnt"), F.lit(0)) / F.col("src_cnt.record_cnt"))) * 100 >= F.col("rule.dq_threshold"),
                F.lit(False)
            ).otherwise(F.lit(True)).alias("threshold_fail_flag"),
            F.col("rule.dq_weightage"),
            F.lit("dquest_task").alias("task_name"),
            F.lit("dquest_job").alias("job_name"),
            F.current_timestamp().alias("aud_insert_date"),
            F.current_timestamp().alias("aud_update_date")
        )

        # final_bad_summary_df.show()
        
        final_bad_summ_table = f"{self.dq_catalog}.{self.dq_db}.dq_bad_summary_by_rule"
        # Insert the final result into the dq_bad_summary_by_rule table
        self.delta_storage.write_to_delta(final_bad_summary_df, final_bad_summ_table)

        return final_bad_summary_df

    def load_object_summary_table(self, bad_summary_df):
        """
        Aggregates the bad summary data and loads it into the object summary table.

        Args:
            bad_summary_df (DataFrame): DataFrame containing the bad summary data.
        """
        # Aggregate the data
        object_summary_df = bad_summary_df.groupBy(
            "object_id", "catalog_name", "schema_name", "object_name", "run_date", "run_time"
        ).agg(
            F.when(
                F.count(F.when(F.col("threshold_fail_flag") == True, 1)) > 0, "Y"
            ).otherwise("N").alias("alert_fail_flag"),  # Check if any threshold_fail_flag is 'Y'
            F.sum("record_cnt").alias("record_cnt"),  # Sum of record counts
            F.sum("error_record_cnt").alias("error_record_cnt"),  # Sum of error record counts
            (F.sum(((1 - (F.col("error_record_cnt") / F.col("record_cnt"))) * 100) * F.col("dq_weightage")) / F.sum("dq_weightage")).alias("health_score"),  # Weighted health score
            F.max("task_name").alias("task_name"),  # Max task name
            F.max("job_name").alias("job_name"),  # Max job name
            F.current_timestamp().alias("aud_insert_date"),  # Current timestamp
            F.current_timestamp().alias("aud_update_date")  # Current timestamp
        )

        # # Show the result (for debugging)
        # object_summary_df.show()

        # Save the result to the object summary table
        self.delta_storage.write_to_delta(object_summary_df, f"{self.dq_catalog}.{self.dq_db}.dq_object_summary")

    def load_summary_by_object_and_category(self, bad_summary_df):
        """
        Aggregates the bad summary data and loads it into the dq_metrics_object_catg table.

        Args:
            bad_summary_df (DataFrame): DataFrame containing the bad summary data.
        """
        # Aggregate the data
        dq_metrics_table_catg = bad_summary_df.groupBy(
            "object_id", "catalog_name", "schema_name", "object_name", "category", "run_date", "run_time"
        ).agg(
            F.sum("record_cnt").cast("bigint").alias("record_cnt"),  # Sum of record counts
            F.sum("error_record_cnt").cast("bigint").alias("error_record_cnt"),  # Sum of error record counts
            (F.sum(((1 - (F.col("error_record_cnt") / F.col("record_cnt"))) * 100) * F.col("dq_weightage")) / F.sum("dq_weightage")).alias("health_score"),  # Weighted health score
            F.max("task_name").alias("task_name"),  # Max task name
            F.max("job_name").alias("job_name"),  # Max job name
            F.current_timestamp().alias("aud_insert_date"),  # Current timestamp
            F.current_timestamp().alias("aud_update_date")  # Current timestamp
        )

        windowSpec = Window.partitionBy("object_id" ,"run_date", "run_time")
        data_quality_dashboard = (
            dq_metrics_table_catg
            .withColumn("overall_health_score", F.round(F.avg("health_score").over(windowSpec), 4))
            .select("object_id", "catalog_name", "schema_name", "object_name", "category", "error_record_cnt", "record_cnt", "health_score", "overall_health_score", "run_date", "run_time", "task_name", "job_name", "aud_insert_date", "aud_update_date")
        )

        # # Show the result (for debugging)
        # data_quality_dashboard.show()

        # Save the result to the object summary table
        self.delta_storage.write_to_delta(data_quality_dashboard, f"{self.dq_catalog}.{self.dq_db}.dq_metrics_object_catg")        





