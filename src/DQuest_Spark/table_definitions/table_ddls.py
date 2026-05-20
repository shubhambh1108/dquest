from dquest_pkg.config.configuration import CONF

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
            CREATE TABLE IF NOT EXISTS {self.dq_catalog}.{self.dq_schema}.dq_rule_assignment (
                row_id BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 1 INCREMENT BY 1),
                object_id STRING,
                source_system STRING,
                catalog_name STRING,
                schema_name STRING,
                object_name STRING,
                column_name STRING,
                rule_name STRING,
                rule_logic STRING,
                rule_catg STRING,
                src_filter STRING,
                dq_threshold INT,
                dq_weightage INT,
                active_flag BOOLEAN
 
            )
            USING DELTA
            """,
            f"""
            CREATE TABLE IF NOT EXISTS {self.dq_catalog}.{self.dq_schema}.dq_rule_assignment_staging (
                -- Unique staging table identity for each request row
                stage_id BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 1 INCREMENT BY 1),
                -- Actual DQ rule columns (same structure as dq_rule_assignment)
                row_id BIGINT,
                object_id STRING,
                source_system STRING,
                catalog_name STRING,
                schema_name STRING,
                object_name STRING,
                column_name STRING,
                rule_name STRING,
                rule_logic STRING,
                rule_catg STRING,
                src_filter STRING,
                dq_threshold INT,
                dq_weightage INT,
                active_flag BOOLEAN,
                -- Approval workflow metadata
                request_id STRING,          
                requester STRING,           
                request_time TIMESTAMP,     
                operation_type STRING,      
                source_page STRING,         
                status STRING,              
                approver STRING,            
                approval_time TIMESTAMP,    
                comments STRING             
            )
            USING DELTA
            TBLPROPERTIES (
                'delta.feature.allowColumnDefaults' = 'enabled'
            )
            """,
            f"""
            CREATE TABLE IF NOT EXISTS {self.dq_catalog}.{self.dq_schema}.dq_user_access (
                user_email STRING,
                source_system STRING,
                access_level STRING,
                is_active BOOLEAN
            )
            USING DELTA
            """,
            f"""
            CREATE TABLE IF NOT EXISTS {self.dq_catalog}.{self.dq_schema}.user_login_details (
                user_email STRING PRIMARY KEY,
                password_hash STRING NOT NULL,
                status STRING
            )
            USING DELTA
            """,
            f"""
            CREATE TABLE IF NOT EXISTS {self.dq_catalog}.{self.dq_schema}.dbx_app_dq_rule_table (
                row_id BIGINT GENERATED ALWAYS AS IDENTITY,
                object_id STRING,
                source_system STRING COMMENT 'Source system context for the rule application',
                catalog_name STRING,
                schema_name STRING,
                object_name STRING,
                column_name STRING,
                rule_name STRING,
                rule_logic STRING,
                rule_catg STRING COMMENT 'Category of the rule, further classifying the rule',
                src_filter STRING COMMENT 'Additional filter applied to the data',
                dq_threshold DOUBLE COMMENT 'Data quality threshold percentage',
                dq_weightage DOUBLE COMMENT 'Weightage of the data quality rule',
                active_flag BOOLEAN,
                created_by STRING DEFAULT current_user(),
                updated_by STRING DEFAULT current_user(),
                aud_insert_date TIMESTAMP DEFAULT current_timestamp() COMMENT 'Date when the record was inserted',
                aud_update_date TIMESTAMP DEFAULT current_timestamp() COMMENT 'Date when the record was last updated'
            )
            USING delta
            CLUSTER BY AUTO
            TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')
            COMMENT 'DQ Rule Table for Data Quality Rules'
            """,
            f"""
            CREATE TABLE IF NOT EXISTS {self.dq_catalog}.{self.dq_schema}.dbx_app_file_upload_status (
              row_id BIGINT GENERATED ALWAYS AS IDENTITY,
              source_system STRING COMMENT 'Source system context for the rule application',
              catalog_name STRING,
              schema_name STRING,
              object_name STRING,
              file_name STRING,
              processed_status STRING,
              created_by STRING DEFAULT current_user(),
              updated_by STRING DEFAULT current_user(),
              aud_insert_date TIMESTAMP DEFAULT current_timestamp() COMMENT 'Date when the record was inserted',
              aud_update_date TIMESTAMP DEFAULT current_timestamp() COMMENT 'Date when the record was last updated'
            )
            USING delta
            CLUSTER BY AUTO
            TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')
            COMMENT 'DQ Rule Table for Data Quality Rules'
            """,

            f"""
            CREATE TABLE IF NOT EXISTS {self.dq_catalog}.{self.dq_schema}.dq_rule_list (
                rule_id INT,
                rule_name STRING,
                rule_desc STRING,
                rule_type STRING,
                rule_sample_logic STRING,
                active_flag BOOLEAN,
                category STRING,
                rule_override_flag BOOLEAN,
                rule_override_common_logic STRING,
                rule_logic_user_guide STRING,
                logic_required STRING
            )
            USING DELTA
            """,
            f"""
            CREATE TABLE IF NOT EXISTS {self.dq_catalog}.{self.dq_schema}.rule_assign_file (
                catalog_name STRING,
                schema_name STRING,
                object_name STRING,
                source_system STRING,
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
                source_system STRING,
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
                source_system STRING,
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
                aud_update_date TIMESTAMP,
                source_system STRING
                )

            USING delta
            """,

            f"""
            CREATE TABLE IF NOT EXISTS {self.dq_catalog}.{self.dq_schema}.dq_violated_record_details (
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
                aud_update_date TIMESTAMP,
                source_system STRING
            )
            USING delta 
            """,

            f"""
            CREATE TABLE IF NOT EXISTS {self.dq_catalog}.{self.dq_schema}.dq_object_health_summary (
                object_id STRING COMMENT 'Unique identifier for the object being summarized',
                catalog_name STRING COMMENT 'Name of the catalog where source object schema resides',
                schema_name STRING COMMENT 'Name of the schema where source object resides',
                object_name STRING COMMENT 'Name of the object being summarized',
                source_system STRING COMMENT 'Source system of the object',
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
                source_system STRING,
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

    def seed_dq_rule_list(self):
        """
        Seed dq_rule_list with standard DQ rules.
        Inserts records only if rule_name does not already exist.
        Safe to run multiple times (idempotent).
        """
    
        merge_sql = f"""
        WITH src AS (
            SELECT
                col1  AS rule_id,
                col2  AS rule_name,
                col3  AS rule_desc,
                col4  AS rule_type,
                col5  AS rule_sample_logic,
                col6  AS active_flag,
                col7  AS category,
                col8  AS rule_override_flag,
                col9  AS rule_override_common_logic,
                col10 AS rule_logic_user_guide,
                col11 AS logic_required
            FROM VALUES
                (1,'NULL_CHECK','Check if column contains null values','standard',
                'Rule Logic not Required',true,'Completeness',true,NULL,NULL,'N'),
    
                (4,'PRIMARY_KEY','Ensure column values are unique','standard',
                'Rule Logic not Required',true,'Uniqueness',true,NULL,NULL,'N'),
    
                (5,'INTEGER_CHECK','Verify column contains only integer values','standard',
                'Rule Logic not Required',true,'Validity',true,NULL,NULL,'N'),
    
                (6,'NUMERIC_CHECK','Verify column contains only numeric values','standard',
                'Rule Logic not Required',true,'Validity',false,NULL,NULL,'N'),
    
                (7,'INVALID_CHARACTER','Check for invalid characters in column values','standard',
                'Rule Logic not Required',true,'Validity',false,NULL,NULL,'N'),
    
                (8,'SPECIAL_CHARACTER_CHECK','Check for special characters in column values','standard',
                'Rule Logic not Required',true,'Validity',false,NULL,NULL,'N'),
    
                (9,'UNWANTED_SPACE_CHECK','Check for unwanted spaces in column values','standard',
                'Rule Logic not Required',true,'Consistency',false,NULL,NULL,'N'),
    
                (11,'PERCENTAGE_CHECK','Ensure column values represent valid percentages','standard',
                'Rule Logic not Required',true,'Validity',true,NULL,NULL,'N'),
    
                (12,'EMAIL_CHECK','Verify column contains valid email addresses','standard',
                'Rule Logic not Required',true,'Validity',false,NULL,NULL,'N'),
    
                (13,'PHONE_CHECK','Verify column contains valid phone numbers','standard',
                'Rule Logic not Required',true,'Validity',false,NULL,NULL,'N'),
    
                (10,'PATTERN_CHECK','Validate column values against a specific pattern','standard',
                '^[A-Za-z0-9]+$',true,'Validity',true,NULL,
                'Custom pattern regexp logic','Y'),
    
                (16,'ERROR_LOV_CHECK','Check for specific list of values error codes','standard',
                'VAL1,VAL2,VAL3...',true,'Validity',true,
                'y|n','specify error-specific values','Y'),
    
                (18,'LENGTH','Verify column values meet the specified length range','standard',
                '1:50',true,'Validity',true,
                '1:06','Specify valid length range','Y'),
    
                (3,'LOV_CHECK','Ensure column values match specified list of values.','standard',
                'VAL1|VAL2|VAL3',true,'Validity',true,
                NULL,'Specify valid list values','Y'),
    
                (14,'DATE','Validate column contains valid date format','standard',
                'YYYY-MM-DD',true,'Validity',true,
                'YYYY-MM-DD','Specify valid date formats','Y'),
    
                (2,'CUSTOM','Check for custom sql written by the user','custom',
                'Requirement: value of column COL1 should not be ABCXYZ / Rule_logic: Select * from table where COL1 in ("ABCXYZ")',
                true,'Custom',true,
                NULL,'User must specify the custom sql','Y'),
    
                (15,'DATE_RANGE','Ensure column values fall within a specified date range','standard',
                '2020-01-01|2024-01-01',true,'Accuracy',true,
                '2020-01-01|2024-01-01','Specify valid date range','Y'),
    
                (17,'RANGE_CHECK','Validate column values against a specific range condition','standard',
                'col1 = 0 or col2 = true',true,'Accuracy',true,
                'verified = 0 or verified = 1','specify range check conditions','Y')
        )
    
        MERGE INTO {self.dq_catalog}.{self.dq_schema}.dq_rule_list tgt
        USING src
        ON tgt.rule_name = src.rule_name
        WHEN NOT MATCHED THEN
            INSERT (
                rule_id,
                rule_name,
                rule_desc,
                rule_type,
                rule_sample_logic,
                active_flag,
                category,
                rule_override_flag,
                rule_override_common_logic,
                rule_logic_user_guide,
                logic_required
            )
            VALUES (
                src.rule_id,
                src.rule_name,
                src.rule_desc,
                src.rule_type,
                src.rule_sample_logic,
                src.active_flag,
                src.category,
                src.rule_override_flag,
                src.rule_override_common_logic,
                src.rule_logic_user_guide,
                src.logic_required
            )
        """
    
        self.spark.sql(merge_sql)
 
    def execute_ddls(self):
        # Create schema

        self.spark.sql(f"CREATE SCHEMA IF NOT EXISTS {self.dq_catalog}.{self.dq_schema}")
 
        # Create tables
        for ddl in self.ddl_list:
            self.spark.sql(ddl)
 
        # Seed rule master
        self.seed_dq_rule_list()







