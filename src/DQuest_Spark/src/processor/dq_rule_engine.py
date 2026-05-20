from pyspark.sql import functions as F
from pyspark.sql import Window
from collections import defaultdict
from dquest_pkg.storage.delta_storage import DeltaStorage
from dquest_pkg.config.configuration import CONF
from dquest_pkg.utils.dq_functions import *
from dquest_pkg.utils.send_email import EmailAlert
from dquest_pkg.utils.checkpoint_functions import write_checkpoint
from datetime import datetime
import time
import random
class RuleEngine():
    def __init__(self, dq_catalog, dq_db, dq_rule_table, object_name, src_temp_view, source_system):
        self.dq_catalog = dq_catalog
        self.dq_db = dq_db
        self.dq_rule_table = dq_rule_table
        self.object_name = object_name
        self.src_temp_view = src_temp_view
        self.source_system = source_system  # ✅ Added

        self.spark = CONF.spark
        self.run_date = CONF.dq_run_date
        self.run_time = CONF.dq_run_time
        self.delta_storage = DeltaStorage()

    def retry_with_backoff(self,func,*args,max_retries=5,retry_delay=10,
        concurrency_errors=("ConcurrentAppendException", "concurrent update"),
        **kwargs):
        """
        Generic retry wrapper with jitter backoff for concurrency-related failures.
        func: function to call
        args, kwargs: parameters passed to func
        """
        random_min = 0.5
        random_max = 10

        for attempt in range(1, max_retries + 1):
            try:
                return func(*args, **kwargs)   # call the function
            except Exception as e:
                error_msg = str(e)
                is_concurrency_error = any(err in error_msg for err in concurrency_errors)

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

                bad_df = self.spark.sql(final_query)

                if bad_df.count() > 0:
                    # load dq_bad_summary_by_rule and dq_final_bad table from bad df
                    
                    self.retry_with_backoff(self.load_bad_final_data, bad_df)

                write_checkpoint(
                    job_id="dquest_job",
                    table_id=f"{src_catalog}.{src_schema}.{src_tbl}",
                    checkpoint_col_name="__updated_at",
                    checkpoint_col_dtype="timestamp",
                    status="SUCCESS",
                    records_processed=src_record_cnt_df.collect()[0].record_cnt,
                    source_system=self.source_system , catalog_name=src_catalog  # ✅ Added
                )
                # Below tables can be loaded irrespective of bad data availability to get dq pct as 100%
                final_bad_summary_df =  self.retry_with_backoff(self.load_bad_summary_data,bad_df,src_record_cnt_df,rule_df)
                self.retry_with_backoff(self.load_object_summary_table,final_bad_summary_df)
                self.retry_with_backoff(self.load_summary_by_object_and_category,final_bad_summary_df)
                

                return 'Success'
        except Exception as e:
            print(f"Rule engine execution failed: {e}")
            write_checkpoint(
                job_id="dquest_job",
                table_id=f"{src_catalog}.{src_schema}.{src_tbl}",
                checkpoint_col_name="__updated_at",
                checkpoint_col_dtype="timestamp",
                status="FAILED",
                records_processed=0,
                source_system=self.source_system , catalog_name=src_catalog  # ✅ Added
            )
            return 'Failed'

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
        grouped_data = defaultdict(dict)

        for item in col_rule_map:
            rule_type = item['rule_type']
            column_name = item['column_name']
            rule_logic = item['rule_logic']
            grouped_data[rule_type][column_name] = rule_logic

        grouped_data = dict(grouped_data)

        for rule, col_dict in grouped_data.items():
            rule_type = rule
            formatted_col_dict =  col_dict      
            if rule_type == 'PRIMARY_KEY':
                query = dq_pk_check(src_catalog, src_schema, src_tbl, src_temp_view,  table_rule_lst, formatted_col_dict)
                if query:
                    q_list.append(query)
            
            if rule_type == 'NULL_CHECK':
                query = dq_null_check(src_catalog, src_schema,src_tbl, src_temp_view, table_rule_lst, formatted_col_dict)
                if query:
                    q_list.append(query)
                
            if rule_type == 'DATE':
                query = dq_date_check(src_catalog, src_schema,src_tbl, src_temp_view, table_rule_lst, formatted_col_dict)
                if query:
                    q_list.append(query)
            if rule_type == 'NUMERIC_CHECK':
                query = dq_numeric_check(src_catalog, src_schema,src_tbl, src_temp_view, table_rule_lst, formatted_col_dict)
                if query:
                    q_list.append(query)
            
            if rule_type == 'RANGE_CHECK':
                query = dq_range_check(src_catalog, src_schema,src_tbl, src_temp_view, table_rule_lst, formatted_col_dict)
                if query:
                    q_list.append(query)
            if rule_type == 'INTEGER_CHECK':
                query = dq_integer_check(src_catalog, src_schema,src_tbl, src_temp_view, table_rule_lst, formatted_col_dict)
                if query:
                    q_list.append(query)
            if rule_type == 'LOV_CHECK':
                query = dq_lov_check(src_catalog, src_schema,src_tbl, src_temp_view, table_rule_lst, formatted_col_dict)
                if query:
                    q_list.append(query)
            if rule_type == 'ERROR_LOV_CHECK':
                query = dq_err_lov_check(src_catalog, src_schema,src_tbl, src_temp_view, table_rule_lst, formatted_col_dict)
                if query:
                    q_list.append(query)
            if rule_type == 'INVALID_CHARACTER':
                query = dq_invalid_char_check(src_catalog, src_schema,src_tbl, src_temp_view, table_rule_lst, formatted_col_dict)
                if query:
                    q_list.append(query)
            if rule_type == 'LENGTH':
                query = dq_length_check(src_catalog, src_schema,src_tbl, src_temp_view, table_rule_lst, formatted_col_dict)
                if query:
                    q_list.append(query)

            if rule_type == 'PERCENTAGE_CHECK':
                query = dq_percentage_check(src_catalog, src_schema,src_tbl, src_temp_view,   table_rule_lst, formatted_col_dict)
                if query:
                    q_list.append(query)
            
            if rule_type == 'FOREIGN_KEY':
                query = dq_foreign_key_check(src_catalog, src_schema, src_tbl, src_temp_view,  row["ref_table"], row["ref_column"], table_rule_lst, formatted_col_dict)
                if query:
                    q_list.append(query)
            
            if rule_type == 'EMAIL_CHECK':
                query = dq_email_check(src_catalog, src_schema, src_tbl, src_temp_view,   table_rule_lst, formatted_col_dict)
                if query:
                    q_list.append(query)
            
            if rule_type == 'PHONE_CHECK':
                query = dq_phone_check(src_catalog, src_schema, src_tbl, src_temp_view,   table_rule_lst, formatted_col_dict)
                if query:
                    q_list.append(query)
            
            if rule_type == 'SPECIAL_CHARACTER_CHECK':
                query = dq_special_char_check(src_catalog, src_schema, src_tbl, src_temp_view,  table_rule_lst, formatted_col_dict)
                if query:
                    q_list.append(query)
            
            if rule_type == 'DATE_RANGE':
                query = dq_date_range_check(src_catalog, src_schema, src_tbl, src_temp_view,   table_rule_lst, formatted_col_dict)
                if query:
                    q_list.append(query)

            if rule_type == 'PATTERN_CHECK':
                query = dq_pattern_check(src_catalog, src_schema, src_tbl, src_temp_view,  table_rule_lst, formatted_col_dict)
                if query:
                    q_list.append(query)
            
            if rule_type == 'UNWANTED_SPACE_CHECK':
                query = dq_space_check(src_catalog, src_schema, src_tbl, src_temp_view,   table_rule_lst, formatted_col_dict)
                if query:
                    q_list.append(query)

            if rule_type == 'CUSTOM':
                query = dq_custom_check(src_catalog, src_schema,src_tbl, src_temp_view, table_rule_lst, formatted_col_dict)
                if query:
                    q_list.append(query)
            
        combined_query = ''
        if q_list:
            combined_query = 'WITH ' + ' ,\n '.join(q_list)
        
        view_union = " "
        for view_list in table_rule_lst:
                viewname = view_list
                view_union = view_union + f"select __key, catalog_name, schema_name, table_name, column_name, value, error_code, error_desc from  {viewname} UNION ALL "
        view_union = view_union.rsplit(' ', 3)[0]
        
        final_view_union = combined_query + "\n" + view_union
        print("\n===== FINAL VIEW UNION QUERY =====\n", final_view_union, "\n=================================\n")  # ✅ Added print
        return final_view_union

    def get_src_record_count(self, src_catalog, src_schema, src_tbl):
        src_df = self.spark.sql(f"SELECT * FROM {self.src_temp_view}")
        src_cnt_by_tbl = {
            "catalog_name": src_catalog,
            "schema_name": src_schema,
            "object_name": src_tbl,
            "record_cnt": src_df.count(),
        }
        src_record_cnt_df = self.spark.createDataFrame([src_cnt_by_tbl])
        return src_record_cnt_df

    def load_bad_final_data(self, bad_df):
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
            F.current_timestamp().alias("aud_update_date"),
			F.lit(self.source_system).alias("source_system")  # ✅ Added here
        )
        final_bad_table = f"{self.dq_catalog}.{self.dq_db}.dq_violated_record_details"
        self.delta_storage.write_to_delta(final_bad_df, final_bad_table)

    def load_bad_summary_data(self, bad_df, src_rec_cnt_df, rule_df):
        temp_bad_sumry_df = bad_df.groupBy(
            "catalog_name", "schema_name", "table_name", "column_name", "error_code", "error_desc"
        ).agg(F.count("*").alias("error_cnt"))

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
            F.current_timestamp().alias("aud_update_date"),
			F.lit(self.source_system).alias("source_system")  # ✅ Added here
        )
        final_bad_summ_table = f"{self.dq_catalog}.{self.dq_db}.dq_bad_summary_by_rule"
        self.delta_storage.write_to_delta(final_bad_summary_df, final_bad_summ_table)
        return final_bad_summary_df

    def load_object_summary_table(self, bad_summary_df):
        object_summary_df = bad_summary_df.groupBy(
            "object_id", "catalog_name", "schema_name", "object_name", "source_system", "run_date", "run_time"  # ✅ Added source_system
        ).agg(
            F.when(
                F.count(F.when(F.col("threshold_fail_flag") == True, 1)) > 0, "Y"
            ).otherwise("N").alias("alert_fail_flag"),
            F.sum("record_cnt").alias("record_cnt"),
            F.sum("error_record_cnt").alias("error_record_cnt"),
            (F.sum(((1 - (F.col("error_record_cnt") / F.col("record_cnt"))) * 100) * F.col("dq_weightage")) / F.sum("dq_weightage")).alias("health_score"),
            F.max("task_name").alias("task_name"),
            F.max("job_name").alias("job_name"),
            F.current_timestamp().alias("aud_insert_date"),
            F.current_timestamp().alias("aud_update_date")
        )
        self.delta_storage.write_to_delta(object_summary_df, f"{self.dq_catalog}.{self.dq_db}.dq_object_health_summary")

    def load_summary_by_object_and_category(self, bad_summary_df):
        dq_metrics_table_catg = bad_summary_df.groupBy(
            "object_id", "catalog_name", "schema_name", "object_name", "source_system", "category", "run_date", "run_time"  # ✅ Added source_system
        ).agg(
            F.sum("record_cnt").cast("bigint").alias("record_cnt"),
            F.sum("error_record_cnt").cast("bigint").alias("error_record_cnt"),
            (F.sum(((1 - (F.col("error_record_cnt") / F.col("record_cnt"))) * 100) * F.col("dq_weightage")) / F.sum("dq_weightage")).alias("health_score"),
            F.max("task_name").alias("task_name"),
            F.max("job_name").alias("job_name"),
            F.current_timestamp().alias("aud_insert_date"),
            F.current_timestamp().alias("aud_update_date")
        )

        windowSpec = Window.partitionBy("object_id" ,"run_date", "run_time")
        data_quality_dashboard = (
            dq_metrics_table_catg
            .withColumn("overall_health_score", F.round(F.avg("health_score").over(windowSpec), 4))
            .select("object_id", "catalog_name", "schema_name", "object_name", "source_system", "category", "error_record_cnt", "record_cnt", "health_score", "overall_health_score", "run_date", "run_time", "task_name", "job_name", "aud_insert_date", "aud_update_date")
        )

        self.delta_storage.write_to_delta(data_quality_dashboard, f"{self.dq_catalog}.{self.dq_db}.dq_metrics_object_catg")
