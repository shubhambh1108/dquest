# Databricks notebook source
def get_env_configs():
    ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
    workspace_id = int(ctx.workspaceId().get())  # 🔴 FIX HERE

    env_map = {
        2714376093624399: ("dev",  "padella_dev"),
        212300845564476:  ("test", "padella_test"),
        1724996243921507: ("prod", "padella_prod")
    }

    if workspace_id not in env_map:
        raise Exception(f"Unknown workspace ID: {workspace_id}")

    return env_map[workspace_id]


# COMMAND ----------

env, dq_catalog = get_env_configs()
dq_schema = "dq_metadata"

print(f"Env: {env}, Catalog: {dq_catalog}")


# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {dq_catalog}.{dq_schema}")

# COMMAND ----------

ddl_list = [
# 2. dq_rule_assignment
f"""
CREATE TABLE IF NOT EXISTS {dq_catalog}.{dq_schema}.dq_rule_assignment (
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
# 3. dq_rule_assignment_staging
f"""
CREATE TABLE IF NOT EXISTS {dq_catalog}.{dq_schema}.dq_rule_assignment_staging (
    stage_id BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 1 INCREMENT BY 1),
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
TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'enabled')
""",

# 4. dq_user_access
f"""
CREATE TABLE IF NOT EXISTS {dq_catalog}.{dq_schema}.dq_user_access (
    user_email STRING,
    source_system STRING,
    access_level STRING,
    is_active BOOLEAN
)
USING DELTA
""",

# 5. user_login_details
f"""
CREATE TABLE IF NOT EXISTS {dq_catalog}.{dq_schema}.user_login_details (
    user_email STRING PRIMARY KEY,
    password_hash STRING NOT NULL,
    status STRING
)
USING DELTA
""",
# 7. dbx_app_file_upload_status
f"""
CREATE TABLE IF NOT EXISTS {dq_catalog}.{dq_schema}.dbx_app_file_upload_status (
    row_id BIGINT GENERATED ALWAYS AS IDENTITY,
    source_system STRING,
    catalog_name STRING,
    schema_name STRING,
    object_name STRING,
    file_name STRING,
    processed_status STRING,
    created_by STRING DEFAULT current_user(),
    updated_by STRING DEFAULT current_user(),
    aud_insert_date TIMESTAMP DEFAULT current_timestamp(),
    aud_update_date TIMESTAMP DEFAULT current_timestamp()
)
USING delta
CLUSTER BY AUTO
TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')
""",

# 8. dq_rule_list
f"""
CREATE TABLE IF NOT EXISTS {dq_catalog}.{dq_schema}.dq_rule_list (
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
"""
]


# COMMAND ----------

for ddl in ddl_list:
    spark.sql(ddl)

# COMMAND ----------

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
        (1,'NULL_CHECK','Check if column contains null values','standard','Rule Logic not Required',true,'Completeness',true,NULL,NULL,'N'),
        (4,'PRIMARY_KEY','Ensure column values are unique','standard','Rule Logic not Required',true,'Uniqueness',true,NULL,NULL,'N'),
        (5,'INTEGER_CHECK','Verify column contains only integer values','standard','Rule Logic not Required',true,'Validity',true,NULL,NULL,'N'),
        (6,'NUMERIC_CHECK','Verify column contains only numeric values','standard','Rule Logic not Required',true,'Validity',false,NULL,NULL,'N'),
        (7,'INVALID_CHARACTER','Check for invalid characters in column values','standard','Rule Logic not Required',true,'Validity',false,NULL,NULL,'N'),
        (8,'SPECIAL_CHARACTER_CHECK','Check for special characters in column values','standard','Rule Logic not Required',true,'Validity',false,NULL,NULL,'N'),
        (9,'UNWANTED_SPACE_CHECK','Check for unwanted spaces in column values','standard','Rule Logic not Required',true,'Consistency',false,NULL,NULL,'N'),
        (11,'PERCENTAGE_CHECK','Ensure column values represent valid percentages','standard','Rule Logic not Required',true,'Validity',true,NULL,NULL,'N'),
        (12,'EMAIL_CHECK','Verify column contains valid email addresses','standard','Rule Logic not Required',true,'Validity',false,NULL,NULL,'N'),
        (13,'PHONE_CHECK','Verify column contains valid phone numbers','standard','Rule Logic not Required',true,'Validity',false,NULL,NULL,'N'),
        (10,'PATTERN_CHECK','Validate column values against a specific pattern','standard','^[A-Za-z0-9]+$',true,'Validity',true,NULL,'Custom pattern regexp logic','Y'),
        (16,'ERROR_LOV_CHECK','Check for specific list of values error codes','standard','VAL1,VAL2,VAL3...',true,'Validity',true,'y|n','specify error-specific values','Y'),
        (18,'LENGTH','Verify column values meet the specified length range','standard','1:50',true,'Validity',true,'1:06','Specify valid length range','Y'),
        (3,'LOV_CHECK','Ensure column values match specified list of values.','standard','VAL1|VAL2|VAL3',true,'Validity',true,NULL,'Specify valid list values','Y'),
        (14,'DATE','Validate column contains valid date format','standard','YYYY-MM-DD',true,'Validity',true,'YYYY-MM-DD','Specify valid date formats','Y'),
        (2,'CUSTOM','Check for custom sql written by the user','custom','Requirement: value of column COL1 should not be ABCXYZ / Rule_logic: Select * from table where COL1 in ("ABCXYZ")',true,'Custom',true,NULL,'User must specify the custom sql','Y'),
        (15,'DATE_RANGE','Ensure column values fall within a specified date range','standard','2020-01-01|2024-01-01',true,'Accuracy',true,'2020-01-01|2024-01-01','Specify valid date range','Y'),
        (17,'RANGE_CHECK','Validate column values against a specific range condition','standard','col1 = 0 or col2 = true',true,'Accuracy',true,'verified = 0 or verified = 1','specify range check conditions','Y')
)

MERGE INTO {dq_catalog}.{dq_schema}.dq_rule_list tgt
USING src
ON tgt.rule_name = src.rule_name
WHEN NOT MATCHED THEN
INSERT *
"""

spark.sql(merge_sql)


# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO dq_metadata.user_login_details tgt
# MAGIC USING (
# MAGIC   SELECT
# MAGIC     'admin' AS user_email,
# MAGIC     '03ac674216f3e15c761ee1a5e255f067953623c8b388b4459e13f978d7c846f4' AS password_hash,
# MAGIC     'active' AS status
# MAGIC ) src
# MAGIC ON tgt.user_email = src.user_email
# MAGIC WHEN NOT MATCHED THEN
# MAGIC INSERT (
# MAGIC   user_email,
# MAGIC   password_hash,
# MAGIC   status
# MAGIC )
# MAGIC VALUES (
# MAGIC   src.user_email,
# MAGIC   src.password_hash,
# MAGIC   src.status
# MAGIC )

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO dq_metadata.dq_user_access tgt
# MAGIC USING (
# MAGIC   SELECT
# MAGIC     'admin'       AS user_email,
# MAGIC     'all'         AS source_system,
# MAGIC     'SUPER ADMIN' AS access_level,
# MAGIC     true          AS is_active
# MAGIC ) src
# MAGIC ON tgt.user_email = src.user_email
# MAGIC AND tgt.source_system = src.source_system
# MAGIC WHEN NOT MATCHED THEN
# MAGIC INSERT (
# MAGIC   user_email,
# MAGIC   source_system,
# MAGIC   access_level,
# MAGIC   is_active
# MAGIC )
# MAGIC VALUES (
# MAGIC   src.user_email,
# MAGIC   src.source_system,
# MAGIC   src.access_level,
# MAGIC   src.is_active
# MAGIC )