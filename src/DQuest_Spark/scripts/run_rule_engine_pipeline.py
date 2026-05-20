from dquest_pkg.config.configuration import CONF
from dquest_pkg.processor.dquest import DQuest
from dquest_pkg.processor.dq_rule_config import DQRules
from dquest_pkg.utils.send_email import EmailAlert
from dquest_pkg.utils.checkpoint_functions import get_last_checkpoint

def run_rule_engine(catalog_name, object_name, source_system):
    # Initialize table parameters
    dq_db = CONF.dq_schema
    dq_rule_table = CONF.dq_rule_table

    # refresh dq rule config table
    rule_list_schema = CONF.spark.table(f"{catalog_name}.{dq_db}.rule_list_file").schema 
    rule_assign_schema = CONF.spark.table(f"{catalog_name}.{dq_db}.rule_assign_file").schema
    # dq_rules = DQRules(rule_list_schema, rule_assign_schema)
    # dq_rules.load_final_dq_table(f"{catalogName}.{dq_db}.{dq_rule_table}")
   
    # Get source filter from rule config table and create a source temp view on which DQ will be executed
    rule_df = CONF.spark.sql(f"""
        SELECT DISTINCT src_filter 
        FROM {catalog_name}.{dq_db}.{dq_rule_table} 
        WHERE concat(catalog_name, '.', schema_name, '.', object_name) = '{object_name}'
          AND source_system = '{source_system}'
    """)
    src_filter = rule_df.collect()[0].src_filter if rule_df.count() > 0 else None
    print("src_filter==> ", src_filter)

    src_temp_view = f"{object_name}_src_temp".replace(".", "_").replace(" ", "")
    try:
        # timestamp filter logic
        last_checkpoint_ts = get_last_checkpoint(object_name,catalog_name)
        
        timestamp_filter = f"(__created_at > timestamp('{last_checkpoint_ts}') OR __updated_at > timestamp('{last_checkpoint_ts}'))"
        if src_filter:
            final_filter = f"{src_filter} AND {timestamp_filter}"
        else:
            final_filter = timestamp_filter

        display(f"CREATE OR REPLACE TEMP VIEW {src_temp_view} AS SELECT * FROM {object_name} WHERE {final_filter}")
        
        CONF.spark.sql(f"CREATE OR REPLACE TEMP VIEW {src_temp_view} AS SELECT * FROM {object_name} WHERE {final_filter}")
    except Exception as e:
        print(f"Error creating temp view for {object_name}: {e}")

    # Create DQuest instance and trigger the rule engine for a specific table (object name)
    dquest = DQuest(catalog_name, dq_db, dq_rule_table, source_system)
    dquest.trigger_rule_engine(object_name, src_temp_view, source_system)

    # Get email table and attachment data for this run
    # email_table_df = CONF.spark.sql(f"""
    #                 select 
    #                 object_id as object_name,
    #                 column_name,
    #                 category as rule_category,
    #                 rule_name,
    #                 coalesce(error_code, 'N/A') as error_code,
    #                 coalesce(error_desc, 'N/A') as error_desc,
    #                 record_cnt,
    #                 error_record_cnt,
    #                 round(health_score, 2) as dq_pct,
    #                 threshold_health_score as threshold_dq_pct
    #                 from {catalogName}.{dq_db}.dq_bad_summary_by_rule
    #                 where run_date = '{CONF.dq_run_date}' and run_time = '{CONF.dq_run_time}'
    #                 order by dq_pct ASC, object_name
    #             """
    #             )
    
    final_bad_df = CONF.spark.sql(f"""
                    select 
                    object_id as object_name,
                    column_name,
                    column_value,
                    error_code,
                    error_desc
                    from {catalog_name}.{dq_db}.dq_violated_record_details
                    where run_date = '{CONF.dq_run_date}' and run_time = '{CONF.dq_run_time}'
                """
                )
    # try:
    #     # instantiate email object and send email
    #     table_desc = "Please find the DQ summary report below:"
    #     attachment_table = "dq_error_rows"
    #     if email_table_df.count() > 0 or CONF.is_notification_enabled == "NO":
    #         email_obj = EmailAlert()
    #         email_obj.send_email(table_desc, attachment_table, email_table_df, final_bad_df)
    # except Exception as e:
    #     print(f"Error sending email: {e}")

# if __name__ == "__main__":
#     catalogName = CONF.dq_catalog
#     object_name_list = spark.sql(f"""
#                                  SELECT distinct object_id 
#                                  FROM {catalog_name}.{CONF.dq_schema}.dq_rule_table 
#                                  where active_flag = true """).collect()
    
#     for row in object_name_list:
#         run_rule_engine(catalog_name, row['object_id'])
