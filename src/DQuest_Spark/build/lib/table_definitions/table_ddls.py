from config.configuration import CONF

class DQ_DDLs():
    def __init__(self, dq_catalog, dq_schema):
        self.dq_catalog = dq_catalog
        self.dq_schema = dq_schema
        self.spark = CONF.spark

        self.ddl_list = [
            f"""
            CREATE TABLE IF NOT EXISTS {self.dq_catalog}.{self.dq_schema}.rule_list_file (
                    rule_id INT,
                    rule_name STRING,
                    rule_desc STRING,
                    rule_type STRING,
                    rule_sample_logic STRING,
                    active_flag STRING,
                    category STRING,
                    rule_override_flag STRING,
                    rule_override_common_logic STRING,
                    rule_logic_user_guide STRING
                )
            USING delta
            """,
            f"""
            CREATE TABLE IF NOT EXISTS {self.dq_catalog}.{self.dq_schema}.rule_assign_file (
                catalog_name STRING,
                schema_name STRING,
                object_name STRING,
                column_name STRING,
                rule_name STRING,
                rule_assigned_logic STRING,
                src_filter STRING,
                threshold DOUBLE,
                weightage DOUBLE COMMENT "Weightage of the data quality rule, used for prioritizing or scoring",
                active_flag BOOLEAN
            )
            USING delta
            """,
            f"""
            CREATE TABLE IF NOT EXISTS {self.dq_catalog}.{self.dq_schema}.dq_rule_table (
                object_id STRING,
                catalog_name STRING,
                schema_name STRING,
                object_name STRING,
                column_name STRING,
                rule_name STRING,
                rule_logic STRING,
                rule_catg STRING COMMENT "Category of the rule, further classifying the rule",
                src_filter STRING COMMENT "Additional filter applied to the data, used to narrow down the source rows",
                dq_threshold DOUBLE COMMENT "Data quality threshold percentage, defining the acceptable limit for the rule",
                dq_weightage DOUBLE COMMENT "Weightage of the data quality rule, used for prioritizing or scoring",
                active_flag BOOLEAN,
                created_by STRING,
                updated_by STRING,
                aud_insert_date TIMESTAMP COMMENT 'Date when the record was inserted into the table',  
                aud_update_date TIMESTAMP COMMENT 'Date when the record was last updated'
            )
            USING delta
            """,
            f"""
            CREATE TABLE IF NOT EXISTS {self.dq_catalog}.{self.dq_schema}.dq_job_execution_detail (
                job_id STRING,
                table_id STRING,
                checkpoint_col_name STRING,
                checkpoint_col_dtype STRING,
                checkpoint_value TIMESTAMP,
                status STRING,
                records_processed BIGINT,
                __created_at TIMESTAMP,
                __updated_at TIMESTAMP
            )
            USING delta
            """
            ,
            f"""
            CREATE TABLE IF NOT EXISTS {self.dq_catalog}.{self.dq_schema}.dq_bad_summary_by_rule (
                object_id STRING,
                catalog_name STRING,
                schema_name STRING,
                object_name STRING,
                run_date DATE,
                run_time STRING,
                column_name STRING,
                category STRING,
                rule_name STRING,
                error_code STRING,
                error_desc STRING,
                record_cnt INT,
                error_record_cnt INT,
                health_score DOUBLE,
                threshold_health_score DOUBLE,
                threshold_fail_flag BOOLEAN,
                dq_weightage DOUBLE,
                task_name STRING,
                job_name STRING,
                aud_insert_date TIMESTAMP,  
                aud_update_date TIMESTAMP
                )

            USING delta
            """,

            f"""
            CREATE TABLE IF NOT EXISTS {self.dq_catalog}.{self.dq_schema}.dq_final_bad (
                __key STRING COMMENT 'Unique row identifier for traceability',
                object_id STRING,
                catalog_name STRING,
                schema_name STRING,
                object_name STRING,
                run_date DATE,
                run_time STRING,
                column_name STRING,
                column_value STRING,
                error_code STRING,
                error_desc STRING,
                task_name STRING,
                job_name STRING,
                aud_insert_date TIMESTAMP,  
                aud_update_date TIMESTAMP
            )
            USING delta 
            """,

            f"""
            CREATE TABLE IF NOT EXISTS {self.dq_catalog}.{self.dq_schema}.dq_object_summary (
                object_id STRING COMMENT 'Unique identifier for the object being summarized',
                catalog_name STRING COMMENT 'Name of the catalog where source object schema resides',
                schema_name STRING COMMENT 'Name of the schema where source object resides',
                object_name STRING COMMENT 'Name of the object being summarized',
                run_date DATE COMMENT 'Date when the run was executed',
                run_time STRING COMMENT 'Time when the run was executed',  
                alert_fail_flag STRING COMMENT 'Flag indicating if the run resulted in an alert or failure',
                record_cnt BIGINT COMMENT 'Records present in source object',  
                error_record_cnt BIGINT COMMENT 'Count of records that encountered errors during the run',  
                health_score DOUBLE COMMENT 'Data quality score calculated for the object',  
                task_name STRING COMMENT 'Name of the task associated with the object',
                job_name STRING COMMENT 'Name of the pipeline associated with the task',
                aud_insert_date TIMESTAMP COMMENT 'Date when the record was inserted into the table',  
                aud_update_date TIMESTAMP COMMENT 'Date when the record was last updated'
            )
            USING DELTA
            PARTITIONED BY (run_date)  -- Partitioning on run_date to improve performance
            """,
            f"""
            CREATE TABLE IF NOT EXISTS {self.dq_catalog}.{self.dq_schema}.dq_metrics_object_catg (
                object_id STRING,
                catalog_name STRING,
                schema_name STRING,
                object_name STRING,
                category STRING,
                error_record_cnt BIGINT,
                record_cnt BIGINT,
                health_score DOUBLE,
                overall_health_score DOUBLE,
                run_date DATE,
                run_time STRING,
                task_name STRING,
                job_name STRING,
                aud_insert_date TIMESTAMP,  
                aud_update_date TIMESTAMP
            )
            USING delta
            """
        ]

    def execute_ddls(self):
        # create schema if not exists 
        self.spark.sql(f"CREATE SCHEMA IF NOT EXISTS {self.dq_catalog}.{self.dq_schema}")

        for ddl in self.ddl_list:
            self.spark.sql(ddl)







