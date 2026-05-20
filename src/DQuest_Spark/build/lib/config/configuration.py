import json
from datetime import datetime
from config.environment import spark
import os

class Configuration:
    def __init__(self, config_path=None):
        config_path = os.path.join(os.getcwd(),'config', 'config.json')
        #config_path = "/Workspace/Users/agrawalsu@hss.edu/DQuest_Spark/config/config.json"
        with open(config_path, 'r') as f:
            config_data = json.load(f)

        self.rule_list_path = config_data['rule_list_path']
        self.rule_assign_path = config_data['rule_assign_path']
        self.dq_catalog = config_data['dq_catalog']
        self.dq_schema = config_data['dq_schema']
        self.dq_rule_table = config_data['dq_rule_table']
        self.max_parallel_threads = config_data['max_parallel_threads']
        self.email_subject = config_data['email_subject']
        self.email_template = config_data['email_template']
        self.is_notification_enabled = config_data['is_notification_enabled']

        self.job_started_date = datetime.today().strftime('%Y-%m-%dT%H:%M:%S')
        self.dq_run_date = datetime.today().strftime('%Y-%m-%d')
        self.dq_run_time = datetime.today().strftime('%H:%M:%S')
        self.spark = spark

        # # Fetch azure_logic app url and api key from azure key vault-
        self.url = "<paste the logic app url>"
        self.emailer_api_key = "<paste the emailer api key for logic app>"
        # self.url = dbutils.secrets.get(scope = "de-secret-scope", key = "dquest-email-logic-url")
        # self.emailer_api_key = dbutils.secrets.get(scope = "de-secret-scope", key = "dquest-email-api-key")
        self.recipients_email_list = ["<paste the email id's>"]

CONF = Configuration()